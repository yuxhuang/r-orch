# 0037. Read the packed backup as a narrow `ustar` profile, with `tar` decoding its fields

- Status: accepted for the inactive archive reader and writer. Dependency resolution, the checks marked pending below
  and first use are open. Supplements [ADR 0017](0017-sqlite-storage.md#packed-backup-for-export-owner-2026-12-24).
- Date: 2026-12-25

## Context

The owner decided on 2026-12-24 that an export is a full backup packed into one uncompressed archive (spec
R80, R113 to R115). The spec fixed the layout, the limits and the admission order. It left the container
format and the library to T23.

The archive is untrusted input. Its reader has to put the manifest first, check each length before reading
or allocating for it, keep to one held descriptor, and refuse whatever the layout does not owe. The database
has no byte cap, and a `ustar` size field ends just below 8 GiB.

A first reader, never merged, decoded the headers by hand. Library-first (ARCHITECTURE §4.8) allows that
only if no maintained crate fits or a binding format rules the crates out. Neither holds for field decoding:
`tar` exposes its header and `pax` decoders on their own, and no release has written an archive that would
bind us to a format.

## Decision

1. **Use a standard format, narrowed.** The container is POSIX `ustar`, plus one `pax` `size` record for a
   member of 8 GiB or more. Everything else is refused. The spec's
   [Packed archive container](../specs/2026-11-20-sqlite-storage.md#packed-archive-container) is the byte-level
   reference. It adds no limit to E539 B and changes none.
2. **Use `tar` 0.4.47, default features off, for `Header` and `PaxExtensions`, and for `Builder` as decision 6 allows.** Orch then maintains its
   own profile and admission rules, and no general tar decoder. Nothing is vendored, forked or patched.
3. **Keep the framing in Orch.** Orch computes member offsets, reads through the held descriptor and checks
   the end of the archive. This part has §4.8's exemption (a), because no iterator in the crate fits:
   - [Raw iteration](https://github.com/composefs/tar-rs/blob/v0.4.47/src/archive.rs) takes each length from
     the base header, so it cannot step over a member whose length is in a `pax` record.
   - Normal iteration folds extension headers into the next member, so Orch would not see them, and reads an
     extension's whole body before the caller can check its length.
   - Both accept a bare end of file or a single zero block as the end, and a checksum summed as signed bytes.

   The code states this exemption in a comment.
4. **Check the raw fields before the crate decodes them.** Its number decoder accepts base-256, trims blanks and
   stops at the first NUL. Its `pax` iterator accepts a last record without a newline and stops at an empty
   line. The profile refuses all of these.
5. **Leave extraction to the confined-directory module** (R102, R113). `Archive::unpack`, `Entry::unpack` and
   `Entry::unpack_in` are not used.
6. **The export writer uses `Builder` for member headers, the `size` record and the end blocks only.** It calls
   `new`, `append` with empty data, `append_pax_extensions`, `get_mut` and `into_inner`. It fills a
   `Header::new_ustar` through its field setters and copies the name into the raw `name` field. It uses no
   method that takes a path or reads file metadata. Orch writes every payload byte and its padding, so that
   each file is compared with its manifest row in the same reading.

## §4.8 evidence

Read on 2026-12-25 from the crate's sources and manifests, the registry and RustSec. No lockfile has been
resolved and nothing has been built with the crate.

| Question | Found | Still pending |
|---|---|---|
| Maintenance | 0.4.47 was published on 2026-12-14 and is not yanked. The project is now `composefs/tar-rs`. | — |
| Advisories | RustSec lists four for `tar`. The newest two, RUSTSEC-2026-0067 and RUSTSEC-2026-0068, are fixed from 0.4.45. | `cargo deny` on the resolved lockfile. No new exception is approved. |
| Toolchain | Declared minimum Rust 1.65; `filetime` 0.2.30 declares 1.75.0. The pin is 1.99.1. | A build with the pinned toolchain. |
| Licence | MIT or Apache-2.0 for both, which `deny.toml` allows. | `cargo deny`; the notices that a distributed binary carries. |
| Features | The only default feature is `xattr`. | That no other crate turns it on in the resolved graph. |
| Cost | Two packages expected, `tar` and `filetime` (77,130 and 17,688 bytes to download). `libc` and `cfg-if` are already locked. | The resolved package count, binary size and build time. |

## Consequences

- **The reader and writer are dormant.** First use requires the container proof plan.
- **First use needs evidence that does not exist yet.** The
  [container proof plan](../plans/2026-11-20-sqlite-storage.md#packed-container-proof-plan) lists it. Results
  from the handwritten reader do not carry over to this one. No archive from an independent writer has been read.
- **The export writer owes the same profile.** In `tar` 0.4.47, `Header::set_size` writes base-256 from 8 GiB
  up, which the reader refuses. The writer has to add the `pax` record and put an octal value in the base field.
- **Ordinary tar files are refused** if they use GNU or v7 headers, long names, links or any other extension,
  even when the content is right. An archive repacked with another tool may therefore not import.
- **A pass is narrow.** It says that the archive's bytes matched its manifest. It does not cover extracted
  files, the database's schema or blob registrations, or permission to restore.
- **Rollback.** Until the first export ships, revert the reader and the dependency together; no stored data
  depends on them. After that, archives exist in this format. A change must then still read them or give their
  owners another way to restore.

## Alternatives considered

- **Decode the fields by hand.** About 100 lines of parsing for untrusted input, with neither §4.8 exemption.
- **Use the crate's iterators.** They cannot enforce the profile, as decision 3 shows.
- **Use the crate for extraction too.** It would open paths taken from the archive, beside the confined-directory
  module that R102 and R113 require. RUSTSEC-2026-0067 was a fault in that code.
- **`ustar` alone.** It would cap the database just below 8 GiB, which the spec does not.
- **GNU base-256 lengths.** An extension outside POSIX, and a second way to state one length.
- **A format of our own.** It would need its own tools and tests and gain nothing over a standard one.
