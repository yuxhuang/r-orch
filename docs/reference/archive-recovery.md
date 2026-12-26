# Archive import recovery

The archive recovery reader, the recovery record writer and the restart preflight of
`--continue` are built and inactive: nothing calls them. This reference specifies the record, the
checks that read it and what is still owed before archive recovery is wired. See
[ADR 0017](../decisions/0017-sqlite-storage.md#archive-recovery-marker-2026-12-25) and the
[storage contract](../specs/2026-11-20-sqlite-storage.md#archive-import-destination-and-recovery).

## Marker and record

The standing `restore-in-progress` marker for archive recovery is format 2. It carries the
project ID, SHA-256 of the admitted archive, SHA-256 of the retained manifest, and the recovery
direction along with the common restore fields. The marker cap is 4 KiB. Its format number is
read first. A missing number or missing archive binding refuses recovery. An unknown number
reports that a newer orch wrote the marker and leaves it in place. The unknown-format
diagnostic gives no manual recovery referral.

The writer creates `archive-recovery/` under the selected data directory as private 0700
scratch, separate from the seven swap members. It refuses when the name is taken or a marker
stands. The verified extracted backup belongs in `input/` beside `record.json`. The record is a
single JSON object of at most 64 MiB in a 0600 file. The reader checks the scratch owner and
exact directory mode and opens the record as a single-link regular file without following a
link or crossing a mount.

The writer replaces the record whole. It writes `record.json.tmp-<32 lowercase hex digits>` in
the scratch directory with mode 0600, syncs it and renames it to `record.json`. A stop or a
failure can leave that temporary file, which is a known scratch entry and is never read.

| Record member | Value |
|---|---|
| `format` | Integer `1`. |
| `boot_id` | Linux kernel boot ID for the recorded identities. The reader validates the hyphenated hexadecimal form and normalizes it to lowercase. |
| `project_id`, `archive_sha256` | The values that must match the standing marker. |
| `data_dir`, `project_dir`, `data_home` | Objects with the canonical UTF-8 `path` and an `identity` containing `device` and `inode`. |
| `projects` | Device and inode of the project record's parent under the data home. |
| `project_record`, `pointer` | `"absent"`, `{"present":{"device":…,"inode":…}}` for a preflighted match, or `{"staged":{"device":…,"inode":…}}` for a file bound before publication. |
| `task_ids` | Exact task ID strings captured once from the verified snapshot at confirmation and carried through rewrites. Recovery uses this list for ASCII case-alias and exact-name adoption checks. |
| `adoptions` | Map from each confirmed exact workspace name to its device and inode. |

The lock, private scratch and match against the marker's project ID and archive digest apply
to the whole record, including `task_ids`. The manifest digest separately binds the retained
manifest. Recovery reads a bounded buffer through a mount-refusing descriptor, matches its
digest against the marker and parses that same buffer. The reader verifies the exact retained
tree and the payload sizes and hashes through confined, mount-refusing opens. It reads the
database as bytes and checks its header and schema version against the manifest. For installed
members, it checks the database hash and generation against the marker. Recovery opens no
SQLite connection.

## Identity and refusal

Recovery checks the independently selected destination against the record. A missing,
unreadable or malformed recorded or current boot ID refuses recovery. On the same boot,
compare recorded device and inode exactly. Across boots, omit only the recorded device
comparison. Canonical paths, inodes, applicable type and owner checks, and bound contents
still apply. Current named and locked data-directory handles must agree on both device and
inode. Each existing live mount and link check still applies, including bind-mount refusal
where mount crossing is prohibited.

After reboot, a replacement volume selected by the owner at the same canonical path is
accepted if its inodes and bound contents match and it passes the other checks. Recovery
cannot distinguish that volume from the original on this evidence.

At both preflight and recovery, the expected project-record bytes are the canonical UTF-8
data-directory path followed by one newline. The mapping must also satisfy R107's one-line
syntax and 4,096-byte limit, even when the record name is absent. The expected `.orch-project` bytes are the project ID
followed by one newline. A preflighted match must retain its binding. An initially absent
entry may remain absent only at a step that allows it. A staged identity can identify the
import's own published entry only under the discovery transition. Qualifying pre-existing
mappings must be accepted through recovery.

Drift, unexpected layout or unverifiable binding refuses with the marker kept. Before the
discovery transition, `--abandon` may proceed when drift is confined to the two discovery
entries and leaves both as found. This exception excludes parent and other binding drift.
A visible `discovery` marker already bars abandonment. Under `back`, only `--abandon` is
admissible.

## Confirmation and rewrite

The caller holds the data-directory lock throughout and extracts and verifies the backup before
confirmation. It supplies the task IDs of the verified snapshot's database, after the task ID
checks that a restore owes; the writer records them as given, in the given order.

Confirmation requires a standing scratch with its `input/`, no marker and no record. It reads
the destination: the locked data directory, the project directory, the data home, the record
parent, both discovery entries and the workspaces that the tasks would adopt. The data home must
exist and be private. A discovery entry must be absent or hold exactly this import's mapping.
The caller shows the adopted names and asks the owner. A declined confirmation changes nothing.
After consent the writer rechecks the entire destination and the required absences. If
`<data home>/projects` was absent, the writer creates and syncs it as a private 0700 directory
using the checked data-home handle and binds the identity of the returned directory. A
subsequent failure can leave that empty private parent after valid consent.
The writer syncs the retained input through mount-refusing file and directory opens,
rechecks the exact destination before publishing the record, and syncs the scratch and data
directory. The first marker may be published only after all of this succeeded.
The 64 MiB cap bounds the encoded record file. Encoding can allocate more memory.

A rewrite applies to a standing `forward` or `discovery` marker. It repeats every recovery
check that `--continue` makes, then records the current boot ID and the identities that passed
those checks. Immediately before publication it compares the destination again using exact
current identities. The task IDs, project ID, archive digest and paths stay as confirmed. A staged discovery
file is bound only under the `discovery` marker and only for a name that holds nothing and was
absent at preflight. A rewrite on a later boot records `"absent"` in place of a staged identity
whose file is not at its name, because the recorded device number can no longer be checked;
publication stages the file again and binds it anew. A rewrite syncs the data directory before
it writes, and the caller acts on the update only after the rewrite succeeded.

## Publication and restart

Marker publication, discovery publication and recovery actions are not built. The restart of
`--continue` is built up to its first restore action. In this order it:

1. locks the existing `orch.lock` without creating anything and publishes the holder record in it;
2. returns with nothing else written when no marker stands, leaving archive scratch and temporary
   marker files as found;
3. makes every recovery check of `--continue`, which includes the read-only final check where only
   that is left;
4. confirms that the data directory and `orch.lock` still have the locked identities;
5. syncs the data directory, removes the eligible temporary marker files and syncs it again, also
   when there were none;
6. repeats the recovery checks and refuses unless the marker, the layout, the record and the
   destination are exactly what step 3 admitted;
7. rewrites the record as described above, confirming the lock identities once more before it
   publishes, and hands on the marker, the layout and the new record with the lock still held.

A refusal or a failed sync ends the restart, and nothing that follows it happens. The handoff
authorizes no change by itself: each later action owes its own checks and syncs. `--abandon` has no
restart preflight yet, and no command chooses between this one and plain restore recovery.

On restart use the existing project and data-directory selection. After the lock is acquired
and the named root and lock identities checked, publish the holder on the existing lock inode
before reading the marker or layout. Verify the binding and legal layout. When only the final
check remains for continuation, verify it read-only before cleanup. Successfully sync the
locked data directory before cleanup or any restore change. Recheck eligible temporary marker
files at removal, remove them unread, and sync again even when there were none. A failed
guarding sync stops the action it guards. Abandonment from `forward` must publish and sync
`back` before the first undo or staging removal.

Publish and sync `discovery` before the first discovery write. Before passing a staged file
descriptor to the record writer, prove exclusive staging in the checked parent, verify the
mapping, expected mode (0600 for the record and 0644 for the pointer) and single link, and
successfully sync the held file. Publish each new entry exclusively without replacement. Publish or verify the project record and successfully sync
its parent before publishing the pointer, including when the parents coincide. If that sync
fails, retain the marker and leave the pointer unpublished. After both entries are in place,
sync both files and both parents, verify both mappings and the final layout, and sync staging
removal before unlinking the marker. Sync the data directory after marker unlink before
retiring scratch. With no standing marker, both recovery commands leave archive scratch
to the archive importer. The later importer may reclaim only proven scratch under the lock
after establishing marker absence and successfully syncing the data directory.

Qualify plain recovery first. Archive writer qualification requires the
[archive import proof plan](../plans/2026-11-20-sqlite-storage.md#archive-import-proof-plan),
including independent restart and installed-state evidence and a separate auxiliary no-atime
proof. Independently check record publication, successful record-parent sync and pointer
publication in that order, followed by the final syncs. Inject record-parent sync failure and
check that the pointer is unpublished, including with a shared parent. For recognized archive
recovery the manual procedure must require both discovery mappings to be finished and
verified before manual marker removal.

Sources are [record writing](../../crates/orch-infra/src/sqlite/restore/recover/archive/writer.rs),
[restart preflight](../../crates/orch-infra/src/sqlite/restore/recover/archive/resume.rs),
[record decoding](../../crates/orch-infra/src/sqlite/restore/recover/archive/record.rs),
[layout admission](../../crates/orch-infra/src/sqlite/restore/recover/archive.rs),
[binding checks](../../crates/orch-infra/src/sqlite/restore/recover/archive/binding.rs) and
[retained-input verification](../../crates/orch-infra/src/sqlite/restore/recover/archive/retained.rs).
