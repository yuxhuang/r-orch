# 0041. The owner may confirm that a remote's closed runs ended

- Status: accepted
- Date: 2027-01-01

## Context
A remote is removed only when each of its runs is confirmed ended. Nothing stored records that, so any remote
that ever had a run could not be removed, also when the machine is gone
([#1573](https://github.com/yuxhuang/r-orch/issues/1573)).

## Decision
`remote.remove` takes `assume_stopped`, false by default. The owner sets it to confirm that the closed runs of
the remote have ended. orch does not check this and does not ask the other machine. Open runs still refuse.
The confirmation applies to one request and is not stored. It is not offered over MCP. The joined daemon admits
it from the owner's command line alone, not from the other sessions that keep the 1.0 catalogue, an agent's
among them. The caller kind is what the client declares, as for the other operations of the command line.

## Consequences
A dead or retired machine can be removed. The owner can be wrong, and a process may then still run there. A
remote added again under the same name inherits the old runs and asks again. Runs past the 64 KiB error limit
are confirmed without having been named. The file daemon does not check runs, so it refuses the field and removes
nothing. Storing confirmed ends later needs its own decision and a migration.
