# 0027. Budget YAML value construction

- Status: proposed. Contract approved for implementation on 2026-12-04; validation ordering amended
  by delegated approval on 2026-12-05. Implementation qualification remains pending.
- Date: 2026-12-05

## Context

A preliminary event guard cannot certify a different decoder's construction, copies, alias expansion or
allocations on refused input. The constructing decoder needs its own checked charges. Directive/name
validation must also account for the safe event parser's scanner work before an event becomes available.

## Decision

Budget value construction on the pinned `saphyr-parser` safe event stream. The
[constructing-decoder amendment](../specs/2026-11-20-sqlite-storage.md#proposed-constructing-decoder-amendment-f-2)
defines the numerical limits, counting/lifetime rules, compatibility restrictions and acceptance checks.
Charge before allocation, copying or alias traversal; account independently for parser/scanner work and
simultaneously live caller allocations. Keep stricter importer limits and explicit-tag refusal.

Every reader hands each event to `AnchorNames` before using it or requesting the next event: shared,
strict, organization including its preliminary pass, importer, guard/arena and both LS/PS correction
passes. The organization preliminary pass must comply or be shown never to receive refused input first.
Refuse a line-initial `%TAG` directive or an invalid anchor/alias name at the first event carrying it,
before requesting a later event and before any orch-side node, tag, alias or decoded-value allocation
for the document. Only the pinned dependency's scanner/parser work through that event may precede
refusal, including lookahead, directive-token storage and parser construction; count it against the
enforced memory limit. Do not claim zero prefix work or copy prefixes per tagged event before refusal.

Require refused-prefix tests for `%TAG`, `%YAML` where already refused, and each invalid name form on
every reader, preserving recorded refusals/diagnostics and measuring peak memory within the selected
limit. The validation-order amendment authorizes no new refusal or newly admitted input; stop and return
changed recorded outcomes to the supervisor. Independent delta review must confirm implementation and
wording agree.

## Consequences

Construction limits and refused-prefix work are explicit; payload ceilings alone do not establish peak
RSS or whole-import memory acceptance. Keep phase-isolated enforcement, atomic refusal, literal linear
work, alias-integrity review and outstanding resource/compatibility checks. Preserve source files and
follow the [reader guide](../manual/yaml-readers.md) for intentional compatibility restrictions. This
record supplies no test result or release qualification and supersedes no accepted ADR;
[ADR 0026](0026-owner-selected-import-memory.md) retains its separate memory decision.
