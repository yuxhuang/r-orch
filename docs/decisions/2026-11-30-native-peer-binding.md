# Persist exact peer identity and consume private challenges

Use the strict `peer_v2` evidence variant for the original controller, alias, key,
worker task and worker-issued session. Legacy peer evidence lacks these fields and
cannot authorize a native transition. No normalization, guessed defaults or backfill.
Migration 008 already bounds evidence; no separate table or protocol change is needed.

The trusted producer observes outside the writer and confirms an opaque one-use
challenge. Native storage consumes the exact request under a mutex shared with
invalidation, checking original elapsed deadline immediately before mutation. This
keeps network I/O outside the writer without converting stored equality into custody.
The mutex covers only native validation/mutation; no external callback runs there.

`SuspendElapsed` exposes existing Linux elapsed samples and no storage-session origin.
A permanently stopped sampler cannot revive an outstanding challenge. Keep provider
installation tied to exact held-owner identity and deny replacement after loss.

The [spec](../specs/2026-11-30-native-peer-binding.md) states the contract and retained
consumer obligations; the [plan](../plans/2026-11-30-native-peer-binding.md) separates
native extraction from actual transport and custody acceptance.
