# 0042. A checked merge without a project Git identity is its own error kind

- Status: accepted
- Date: 2027-01-02

## Context
A checked workspace merge runs Git in the closed environment of
[ADR 0029](0029-workspace-tool-launch-on-process-manager.md), decision 3. System and global Git configuration
and inherited `GIT_*` variables do not reach it. In a project that sets no name or address of its own, Git can
derive a different address or stop before it checks for conflicts
([#1806](https://github.com/yuxhuang/r-orch/issues/1806)). The owner chose that only the project's own settings
count. Values found elsewhere are not passed in. The existing error kinds cannot tell this refusal from any
other failed merge, and `orch_core::Error` is listed in [`docs/TRAITS-FROZEN.md`](../TRAITS-FROZEN.md) §1.

## Decision
`orch_core::Error` gains one kind, `WorkspaceMergeIdentity { branch: String }`. The existing kinds do not change.

Before it starts the merge, orch reads `user.name` and `user.email` from the project repository's local
configuration, without included files. If either is missing, blank or contains a line break, orch returns this
error and does not start the merge. Otherwise both values are used for the author and the committer of the merge
commit.

Where the merge is refused, the code recognises the error by its type. Saved results and peer reports carry it
as text, and there it is recognised by its fixed opening words, `MERGE IDENTITY REQUIRED:`. Neither the stored
format nor the wire format changes. A native peer worker reports it as the existing `IntegrationFailed` outcome,
and only when the task's proof matches the error recorded on its run, so agent output that merely starts with
these words does not count.

## Consequences
The task goes to Review. Its proof carries the error text with the two commands to run in the project repository:

```sh
git config --local user.name "Your Name"
git config --local user.email "you@example.com"
```

The task branch and work folder are kept, and the same text gives the command that merges the branch by hand.

This differs from 1.0, which ran Git in orch's own environment, so one global identity could serve every project.
For checked merges every project needs its own values. On a peer worker they belong in the worker's project
repository.

The opening words are now a contract. If they change, orch no longer recognises the refusal in results already
saved or reported by a peer of another version. A controller that does not know them shows the same text as a
remote merge conflict. Code that matches every kind of `orch_core::Error` must handle the new one. This decision
activates nothing.
