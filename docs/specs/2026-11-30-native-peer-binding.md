# Native peer binding

Status: inactive native storage provider; live peer producer remains separate.

Persist the exact original peer binding in migration 008's existing evidence column:
`kind=peer_v2`, original `controller_id`, routing `alias`, `execution_key`, worker
`worker_task_id`, and worker-issued `session`. Do not derive these from mutable
configuration or reconstruct them after a lost acknowledgement.

The strict tagged JSON codec rejects duplicate, unknown, missing and non-string
members. Reject invalid/empty identifiers and encoded evidence above 4096 bytes.
Controller and worker identifiers allow ASCII alphanumeric, underscore, hyphen and dot;
controller/worker instance ids are at most 128 bytes and task id at most 64 bytes.
Alias is at most 1024 bytes, starts alphanumeric and contains lowercase ASCII letters,
digits or hyphens. Execution key is 1–256 bytes with no control characters. Session
is `<worker-instance>:<nonce>`; nonce is 32–128 ASCII alphanumeric/underscore/hyphen bytes.
Keep legacy local and peer encodings unchanged. Legacy peer is discovery only.

Install `PeerAuthority` once with the exact held DataDir Arc. Default storage has no
provider; equal paths or reconstructed holders do not qualify. Dropping authority
permanently invalidates its links and challenges. Replacement installation refuses.

A trusted transport owner obtains a `PeerLink`, captures a challenge before observation,
and confirms only after independently verifying live custody and the exact correlated
response. `PeerTransition` includes project, current session, optional immediate prior,
full lease, evidence and `PeerAction` (Reserve, Reattach or Renew). Confirmation alone
writes nothing. Native consumption requires exact request equality and burns proof once,
even if SQL or commit later fails. Strings and running labels cannot establish custody.

One alias replacement invalidates its old link. Disconnect, takeover, completion and
collector loss must invalidate the appropriate link or key. Superseding a key's challenge
invalidates the previous one. Limit links and pending challenges per link to 1024.

At consumption recheck held owner, known-active current session, predecessor, full
binding/lease/lineage/epoch, nonterminal task/run, current link and original five-second
suspend-aware deadline. Serialize invalidation with consumption; recheck elapsed after
entity decoding immediately before mutation. Clock read failure, origin change or
regression permanently disables the provider. An exact duplicate binding is inert;
a conflicting tuple refuses. Unknown acknowledgement never authorizes another Submit.

Verification covers strict/legacy codecs, real SQLite reserve/reopen/reattach/renew,
independent tuple mismatches, stale/replayed/superseded challenges, terminal races,
owner loss, elapsed failure and committed/rolled-back unknown outcomes. These fixtures
prove the provider, not actual network custody or a mixed-binary compatibility matrix.

Rollback never rewrites/deletes a new row to satisfy an older strict decoder. Full-set
discovery refusal and Bound/Local inconsistency rejection remain consumer obligations.
Actual old/new binary, physical suspend, second host, transport, reservation and custody
proof remain held. C3 retains tombstones and query-plan/history checks before activation.
The file daemon and protocol remain unchanged; no dependency or runtime wiring is added.
