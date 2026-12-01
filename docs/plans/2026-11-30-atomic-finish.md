# Inactive atomic supervisor finish

status: active
owner: backend engineering
date: 2026-11-30
spec: [Atomic finish](../specs/2026-11-30-atomic-finish.md)

## Goal and design

Extract the existing finish contract and corrected implementations onto the independent native usage codec foundation, based on public main. Keep a single atomic operation across native and reference stores; reuse SQLite savepoints and existing schema. Retain first results independently from deletable run usage. Import only finish registry hunks, not daemon-owned writes or restart state. See [ADR](../decisions/2026-11-30-atomic-finish.md).

## Tasks

| Id | Task | Covers | Scope | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T1 | Extract port and memory, file and native implementations | R1–R4 | core store/finish; infra storage/v2/finish and sqlite/finish plus their registries | independent native usage codec foundation | targeted finish tests | this draft |
| T2 | Extract conformance and containment tests | R1–R4 | engine storage_contract/finish_v2 and finish_n5; infra finish tests and sqlite_storage_bridge | T1 | `cargo test -p orch-infra --test sqlite_storage_bridge finish`; infra/core finish unit tests | this draft |
| T3 | Confirm inactive boundary and qualify | R5 | changed-file audit; this specification and changelog | T2 | development fast, Linux CI check/test | this draft |

Tests retain the donor cases. The conformance fixtures are embedded in the owned finish test module and registered by the owned bridge test, avoiding edits to unrelated engine test registries. Use the existing instance-local commit probe for unknown-outcome tests instead of importing a separate fixture subsystem. This is one compiling concern, expected below 5,000 changed lines; split at the port boundary if it exceeds that limit.

## Status

T1–T2 implemented. T3 qualification is pending. Native finish depends on the independent usage codec so ordinary Run writes preserve observations. No prerequisite on private aggregate history, runtime transport or activation.

## Test plan

Synthetic Linux native/reference/memory conformance including all-table rollback, retained results after reopen, exact UTF-8 byte bounds and unknown commit readback. Run development fast; CI is the publication gate per owner policy. Preserve earlier producer failures; these checks do not waive them.

## Rollback and compatibility

No migration or daemon switch. Revert the foundation before any dependent activation. Existing file daemon remains unchanged.

## Documentation

Specification, this plan, ADR and per-PR changelog fragments. No user manual change for an inactive API.
