# Removing a remote whose closed runs have no confirmed end

status: approved
owner: the project owner
date: 2027-01-01
plan: [../plans/2027-01-01-remote-remove-assume-stopped.md](../plans/2027-01-01-remote-remove-assume-stopped.md)

## Source
> 1. A plain remove stays fail closed and names the runs.
> 2. One optional argument on `remote.remove` (default false, unknown to older callers, no list of names)
>    confirms that the named, already closed runs have ended; the removal then goes through.
> 3. Open runs still refuse: cancel first.
> 4. Owner only, never an agent or worker. Nothing stored, nothing sent to the other machine; the text says
>    orch could not check.
> 5. MCP does not offer it. The same registration fence; the set of closed runs is read again inside the removal.

The owner's decision on [issue 1573](https://github.com/yuxhuang/r-orch/issues/1573).

## Requirements

| Id | Requirement | Source | Priority | Acceptance check (Linux) |
|---|---|---|---|---|
| R1 | `remote.remove` shall take `assume_stopped`, a boolean that is false when absent and is not written when false. | 2 | must | `orch-proto` `tests/catalogue.rs::remote_remove_omits_assume_stopped_until_it_is_set` |
| R2 | Without it, the joined daemon shall refuse while the store ties any run to the alias, name the runs and say that orch could not check. | 1, 4 | must | `orch-engine` removal tests; `orch-daemon` registry message tests |
| R3 | With it, the joined daemon shall remove the selected registration when every such run is closed. | 2 | must | `orch-engine` `assumed_stopped_removes_closed_runs_and_a_re_added_alias_asks_again` |
| R4 | With it, the daemon shall refuse while any such run is open, name the open runs and say to cancel them. | 3 | must | `orch-engine` `assumed_stopped_still_refuses_open_runs_and_rereads_the_set` |
| R5 | The runs shall be read inside the removal, under its ownership of the alias, on every request. | 5 | must | the R4 test |
| R6 | A caller that is not the owner shall be refused before any read or edit. With `assume_stopped`, the joined daemon shall also refuse every owner session but the command line: an agent's, the TUI and the web server. | 4 | must | `orch-daemon` `tests/ops_authorization.rs::only_the_local_owner_confirms_a_remote_removal`; `registry_confirmed_removal_is_refused_before_the_host_is_asked` |
| R7 | `orch remote remove` shall offer `--assume-stopped`; its help and success text shall say orch could not check. MCP shall not offer the operation. | 4, 5 | must | `orch-cli` `remote` unit tests; `tests/mcp_contract.rs` |
| R8 | The file daemon, which does not check a remote's runs, shall refuse a request that sets `assume_stopped` before it changes anything. Without it, its removal is unchanged. | 2 | must | `orch-daemon` `ops::peripheral::tests::remote_handlers_validate_and_round_trip_registry_and_listen_preferences`; `orch-cli` `remote_registry_and_preferences_round_trip_via_rpc` |

A run is **open** when a lease names it, a peer reservation of it is not closed, or its run row's status is not
one of `succeeded`, `failed`, `timed_out` or `cancelled`. Every other run that the store ties to the alias is
closed. A restart binding alone does not hold a run open: it outlives the lease of a finished run.

## Non-goals
No stored confirmation, column, schema or migration. No list of names. Nothing is sent to the other machine.
The file daemon gains no run check: it refuses the field (R8), and its removal without it is unchanged.

## Constraints
A daemon that does not know the field refuses a request that sets it, so it fails closed. A request without
the confirmation is byte-identical to the earlier one.

The error message stays limited to 64 KiB. It names whole runs up to that size and counts the rest; the wire
has no way to list the counted ones. **Known gap before first use:** with more runs than fit, the owner
confirms runs they were not shown.

Security checklist: n/a (no new listener, process or file; the field is a boolean).

## Verification environment
In-process tests with an invented project in a temporary folder, locally and on Linux CI. The one exception is
R8's `remote_registry_and_preferences_round_trip_via_rpc`, which starts a temporary daemon and runs on Linux CI.

## Open questions
- The 64 KiB gap above, before the joined daemon is first used.

## Verification
Filled in by the PR that completes the work.
