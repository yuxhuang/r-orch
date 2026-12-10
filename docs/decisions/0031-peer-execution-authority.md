# 0031. Negotiate peer execution observations without changing legacy operations

- Status: proposed; additive storage and transport slice implemented, native consumption pending
- Date: 2026-11-30
- Spec: [T12 peer execution authority](../specs/2026-11-30-peer-execution-authority.md)

## Context

Protocol 1 permits optional fields only. Current Submitted and SyncState identify stored mirrors; a
rehydrated LinkHub stream exists before a worker reply. Neither proves original-execution custody. Existing
Peer restart data fits alias/key/session, but its backend verifier deliberately refuses it. Extending the
legacy reconnect path to treat those strings as authority would grant an unproved renewal. Disabling legacy
peers would instead break B15/R89. Both are excluded by the authority decision.

## Decision

Separate legacy discovery from negotiated authority.

Keep every existing frame variant and every unnegotiated operation. The following optional JSON
fields are readable when omitted and omitted when unused (`serde(default)` plus
`skip_serializing_if`).

| Existing container | New field | Meaning |
|---|---|---|
| Hello, Welcome | `execution_authority: u32` | Version 1 support. Negotiate only when both explicitly send 1 on this connection. Missing or an unknown integer means unsupported, never inferred from release version. |
| Submit | `execution_authority: u32` | Value 1 opts this reservation into session binding, only after negotiation. Omit for every legacy submission. |
| Submitted | `execution_session: string` | Worker-issued original reservation identity for an opted-in submit. It is binding/discovery data, not proof of running. Never fabricate it for a legacy mirror. |
| Attach | `authority_challenge: { session: string, nonce: string }` | Observe this outer `exec_key` without submitting it. Preserve existing `after_seq` event replay and Gap behavior. |
| SyncItem | `execution_observation: { session: string, nonce: string }` | Reply to that challenge with the original key and mirror. A `running` item requires currently owned supervision and streams. A `finished` item carries the original mirror’s settled outcome after its attached output has drained. |

An authority Attach receives its ordinary replay/Gap and a SyncState item for the challenged key, with
observation absent on refusal. Only negotiated authority Attach permits this additional reply. An old
Attach gets exactly its old behavior. No Sync request is needed just to observe: Sync carries a full active
set and can cancel omitted mirrors. The initial reconnect Sync remains unchanged and complete; the controller
waits for its existing Ping/Pong fence before issuing observation Attach. Unsolicited sync/state updates
never satisfy a challenge. An unsolicited terminal for a held native execution requests a terminal
challenge. Only the challenged `finished` item supplies the outcome for native close. A running response
can authorize only a running transition, and a terminal response can authorize only close.

### Identity, freshness and limits

The immutable worker session is `<worker_instance_id>:<reservation_nonce>`. The first component uses the
existing nonempty, at-most-128-byte instance-id allowlist; colon is not an allowed instance-id byte. The
reservation nonce and challenge nonce each contain 32–128 ASCII alphanumeric, underscore or hyphen bytes,
are independently generated from random identifiers, and are never reused. Session length is at most 257
bytes. Keep outer execution-key validation (1–256 bytes); reject invalid evidence, never trim or sanitize
it into a matching identity. Unknown object fields may be ignored for additive evolution; missing required
members inside an offered observation do not become a positive observation.

Keep the original alias and key and carry the exact session in `ExecutionIdentity::PeerV2` for
negotiated authority. The older `Peer` identity remains discovery data.
The instance-id prefix must equal the worker identity seen at original submit and on the verifying link;
that identity is routing context, never sufficient evidence alone. The worker associates the session with
the original controller id, execution key and mirror reservation before acknowledging it, then associates
actual owned supervision with that same session. A liveness response requires that supervision. A
duplicate submit may report the original session but must never create a replacement session or
launch another execution. An existing mirror lacking a session stays legacy.

The controller persists the original binding during the submit lifecycle before granting native authority.
An uncertain/lost acknowledgement is not permission to resubmit or reconstruct authority from current
mutable configuration. Hold the native reservation pending verified resolution or fenced closure. Source
wiring/persistence outside the peer producer's scope needs a named substantive upstream producer before use.

Allow one outstanding challenge per alias/key and at most 1,024 per link; reject excess requests without
allocating an unbounded queue. A new challenge supersedes the old one. Accept a response only on the link
that issued it, for its original key/session/mirror, at most 5,000 ms into the local suspend-aware window,
and before any disconnect, takeover, completion or cancellation invalidates it. The verified capability
expires on the same deadline and is consumed once by the fenced native transition. Local elapsed clock
failure/regression refuses; peer wall-clock text is never trusted. No polling, retry-budget or latency
service guarantee is introduced by this validity bound. Respect the existing 1 MiB frame cap: count the
new envelope before enqueue, bound requests, and treat omitted/skipped/chunked replies as unavailable
unless the exact matching item is received. No old prompt/event size behavior may change on a legacy path.

### Ownership and settlement

The worker checks a live owned supervision/stream record under its current session generation, serializing
that check with collector loss, completion and cancellation. Socket replacement invalidates outstanding
observations while preserving the execution session. After restart the worker needs independently
recovered original supervision before it can answer with `running`. A settled, drained mirror with the exact recorded session can answer with `finished`
after restart. This contract grants no automatic recovery of a worker supervisor that died.

The controller's trusted provider must validate the whole response and expose a private, one-use verified
capability, not a public constructor from persisted strings. The backend rechecks current lease/epoch,
original execution binding, active daemon restart session and observation validity at mutation time. A
response that was valid when read cannot renew a lease already completed or superseded. Do not perform
network I/O while holding the writer transaction; observe first, then validate/consume within the existing
fenced transition. Never hold a writer awaiting an unavailable peer.

In the terminal storage and transport slice, the writer matches the exact confirmed outcome and
checks its projected finish fields. Review and integration failures keep the workspace and require
Review for an in-progress task, or preservation of its already-moved status. Other outcomes leave
ordinary receiver review policy applicable. The native runtime that supplies the finish decision
and consumes this path is pending.

The transport can retire a key and permit key-only acknowledgement after a known commit or an exact
Owner snapshot of the original Closed reservation. The indexed lookup uses the caller project,
alias and key. Transport also checks the original controller, alias and key on its lookup result.
Once closure is known, eviction removes the retained stream, outcome, execution, original binding
cache and challenge state, even when an acknowledgement cannot be sent.

Held native keys stay in the active set through UNKNOWN, EOF and reconnect. A negotiated link
refuses Sync if the complete active set exceeds one frame. On the negotiated native transport,
unclassified terminal delivery uses the Owner point-lookup interface before choosing hold,
Closed acknowledgement or legacy acknowledgement for an absent row with no tracked native
state. Allow one outstanding lookup per alias and key within the 1,024-per-link limit. A reply
from a superseded generation or an evicted lookup cannot restore custody. Production facade
wiring for the lookup and closure consumer is pending.

Running and terminal observations use the same trust boundary. A malicious authorized worker or
an on-path party able to echo the challenge can forge evidence. The transport and identity
authentication work in 1.3 and 1.4 is the release event for addressing that residual.

## Alternatives and consequences

- New wire variants/protocol bump: rejected; old enum decoders reject unknown variants and no bump is authorized.
- Promote SyncState/Hello/rehydrate/PID to proof: rejected; those paths lack independent original custody.
- Refuse all old peers: rejected; it changes the legacy operation contract. Refuse native authority only.
- Put challenges on repeated partial Sync: rejected; omitted active keys can cancel unrelated work. Attach isolates observation from orphan cleanup.

The producer must prove both actual-binary legacy directions, positive continuity and every refusal row of
the spec. Independent code/security review covers the actual successor including this writer overlay.
No schema or new storage format is granted; if preserving the binding requires one, escalate before coding
it. TLS, authentication, physical proof and downstream admission have separate gates. Confirm the
ADR number against the landing base. The central ADR index remains with its owner.
