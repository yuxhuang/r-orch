# Database-issued restart authority

Use the existing SQLite writer, operation savepoints and exclusive DataDir owner.
An additive migration stores session history, current head and exact original bindings.
A caller-selected token, process PID alone or mutable remote configuration cannot
establish restart authority. A separate side database would lose atomicity.

Burn startup admission even on rollback or unknown commit. Permit original-unit binding,
then publish shared activation only after a known successful receipt. This conservative
choice requires release/reacquire after uncertainty; discovered equality alone is not
proof that authority was activated. The receipt waiter survives waiting-caller loss.

Use `/proc/uptime` with boot UUID checks for Linux suspend-aware elapsed observations.
It avoids unsafe code and new dependencies, has centisecond precision, and makes no
sub-centisecond claim. A failed observation lifetime cannot be replaced to revive an
outstanding deadline. Runtime wake ordering remains a separate obligation.

The public finish foundation was inspected: these restart operations import no finish
type. Extract independently from main. Reserve the consumer-specific `LeaseWrite::close_peer`
and its finish outcome for reservation. Shared registry edits remain sequential.

See the [spec](../specs/2026-11-30-restart-session-authority.md) and
[plan](../plans/2026-11-30-restart-session-authority.md). No daemon activation is authorized.
