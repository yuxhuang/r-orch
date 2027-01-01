//! Every test that needs isolation is named in `.config/nextest.toml`.
//!
//! `cargo test` ran one test binary at a time and let libtest thread the tests
//! inside it. `cargo-nextest` runs **every test in its own process**, which
//! changes two things at once: a process-global `static` lock no longer
//! serialises anything (there is nothing left to share), and two test binaries
//! that each watch the host's process table can now run at the same time. The
//! first is harmless, the second is a flake.
//!
//! The in-crate guards are not removed: `crates/**` is frozen for this change
//! (ADR 0022 decision 4), and they still serialise a plain `cargo test`. What
//! this test does is force every host-wide observation and every process-global
//! lock to be *classified*: either `.config/nextest.toml` names its binary, or
//! the ledger below records why it needs no entry. A new one that is in neither
//! fails here, with the two ways to fix it, rather than becoming an
//! intermittent failure somewhere else.
//!
//! An `Exclusive` or `Group` row states the **hazard**, not the lock. A lock is
//! inert under nextest, so a row that pointed at one would tell the next reader
//! that deleting the lock makes the entry unnecessary — the opposite of true.
//!
//! This is a source scan, like the other guards in `xtask/tests`. It is
//! deliberately over-eager — a self-scoped `/proc/self` read is flagged too —
//! because a pattern that is cheap to classify is cheaper than one that is
//! missed. It fails in both directions: an unclassified hit fails, and a
//! classification whose pattern has gone fails as stale.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

const CONFIG: &str = include_str!("../../.config/nextest.toml");
/// The two other readers of the pass split. The configuration defines it; the
/// gate and the ambient CI job must run exactly the passes it defines.
const GATE: &str = include_str!("../src/gate/nextest.rs");
/// The gate's commands: one `nextest run` per pass and the one listing that is
/// the expected set both are judged against.
const SUITE: &str = include_str!("../src/gate/suite.rs");
const CI: &str = include_str!("../../.github/workflows/ci.yml");
/// This file quotes every pattern it searches for, so it cannot scan itself.
const SELF: &str = "xtask/tests/nextest_isolation.rs";

/// Why a file that matches one of the patterns needs no configuration entry,
/// or which entry covers it and what hazard that entry answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// The owning test binary must be named by an override that gives it
    /// host-wide exclusivity. The string is the hazard, with line numbers.
    #[expect(
        dead_code,
        reason = "no whole binary needs it today; the rules below still hold one to it"
    )]
    Exclusive(&'static str),
    /// The owning test binary must be named by an override that puts it in a
    /// `max-threads` test group. The string is the hazard.
    Group(&'static str),
    /// The owning test binary must be the whole of the alone pass: it runs in
    /// its own `nextest run`, with nothing else on the host, but its own tests
    /// in parallel with each other. The string is the hazard.
    AlonePass(&'static str),
    /// Every observation is scoped to something this test owns — its own pid,
    /// process group, sandbox directory or scene — so a neighbour cannot be
    /// mistaken for its own work.
    Scoped(&'static str),
    /// A process-global `static` whose effect nextest removes by giving each
    /// test its own process. Nothing is shared, so nothing needs serialising.
    PerProcess(&'static str),
    /// Not test code, or the implementation the tests drive rather than a test
    /// that depends on a host-wide answer.
    Production(&'static str),
}

/// Tests that are host-exclusive on their own, inside a binary that is not.
/// The configuration gives each of these a test-level override; anything here
/// must be there and anything there must be here.
///
/// The port-reuse entry is host-exclusive rather than moved into the alone pass on
/// purpose. Its hazard is the same released-and-rebound ephemeral port, and in
/// the alone pass it would compete for ports with the 42 tests that pass runs
/// in parallel — worse than what it had under `cargo test`, where its binary's
/// own mutex meant no sibling ran beside it. Host-wide exclusivity reproduces
/// that, and for one test it costs one test's duration.
const EXCLUSIVE_TESTS: &[(&str, &str)] = &[(
    "crates/orch-cli/tests/daemon_nodaemon_matrix.rs",
    "web_answers_503_when_the_daemon_dies_while_serving_and_starts_nothing",
)];

/// Helpers that release a listener and return its address for a later bind.
/// Callers must be covered by the alone pass, host-wide exclusivity, or a
/// test-level reservation in `EXCLUSIVE_TESTS`.
const PORT_REUSE_HELPERS: &[&str] = &["free_loopback_port()", "probe_reusable_peer_port()"];

/// Every file under `crates/` and `xtask/` that matches a pattern below, with
/// its verdict. Keep it sorted by path. A row whose file matches nothing is
/// stale and fails, so a deleted or fixed pattern cannot leave a lie behind.
const LEDGER: &[(&str, Verdict)] = &[
    (
        "crates/orch-cli/src/commands/import/consent.rs",
        Verdict::Scoped(
            "reopens only the current CLI's own terminal stdin and stderr via /proc/self/fd",
        ),
    ),
    (
        R119_CONSENT,
        Verdict::Scoped(
            "observes only the fixture's own import child's thread wait channels to establish \
             that its private stdout pipe has stalled",
        ),
    ),
    (
        "crates/orch-daemon/src/import.rs",
        Verdict::PerProcess(
            "the cfg(test) SERIAL and COMPLETION_PAUSE mutexes are local to each nextest process: \
             SERIAL keeps the work counters of in-process imports apart under a threaded runner, \
             and the pause hook takes the pause only for its test's temporary destination",
        ),
    ),
    (
        "crates/orch-daemon/src/import/confirmed.rs",
        Verdict::Production(
            "PENDING holds each source binding between an offline import's reporting and \
             confirmed passes, keyed by the identity of that attempt's cancellation Arc. The \
             mutex and the directory descriptors it keeps belong to one process and take no \
             file lock, so test processes share no host resource through it",
        ),
    ),
    (
        "crates/orch-daemon/src/ops/authorization/joined_changes/attachments/ordinary.rs",
        Verdict::Production(
            "publish_paths opens this process's own /proc/self/fd to read back the objects it \
             holds; needs no host-wide scheduling",
        ),
    ),
    (
        "crates/orch-infra/src/data_dir/provenance.rs",
        Verdict::Scoped(
            "reads only this process's own /proc/self mountinfo, fdinfo and fd links to place a \
             descriptor it holds; the tests use their own temporary directory and a synthetic \
             mount table",
        ),
    ),
    (
        "crates/orch-daemon/src/restore_listener.rs",
        Verdict::Scoped(
            "checks procfs and the identity of one directory descriptor held by this process; \
             it makes no host-wide process observation",
        ),
    ),
    (
        IMPORTED_R39,
        Verdict::Scoped(
            "the offline CLI and Git use a cleared environment and fixture-owned directories. \
             The fixture waits for its own gated child, signals only through that child's owner, \
             and checks process working directories only against its private fixture root",
        ),
    ),
    (
        "crates/orch-engine/src/orchestrator/lifecycle_v2/start/tests.rs",
        Verdict::Scoped(
            "the Linux reconciliation controls open /proc/<pid>/stat only for their own direct \
             fixture child, using its owned Child handle before collection",
        ),
    ),
    (
        "crates/orch-infra/src/blob/store/temporaries.rs",
        Verdict::Scoped(
            "the cfg(test) open-descriptor check reads only this process's own /proc/self/fd and \
             matches only the canonical path of a file in the test's own temporary directory",
        ),
    ),
    (
        "crates/orch-infra/src/data_dir/confined.rs",
        Verdict::Scoped(
            "publication addresses only its own staging descriptor through /proc/self/fd; \
             the cfg(test) crash fixture re-executes and observes only its own child and private directory",
        ),
    ),
    (
        "crates/orch-cli/tests/import_full_family/task_staging.rs",
        Verdict::PerProcess(
            "ONE_AT_A_TIME only serialises the in-process import timings under a threaded runner; \
             nextest gives each test its own process and each import its own temporary directory",
        ),
    ),
    (
        "crates/orch-cli/src/import_runtime.rs",
        Verdict::Scoped(
            "cfg(test) and cfg(linux) only: stack_mapping_bytes at :76 reads this process's \
             own /proc/self/maps and keeps the one mapping that contains the address of a \
             local of the executing thread, to size that thread's own stack under the \
             import runtime the test itself builds. It is the file's only match. Another \
             test process has its own maps, so no neighbour can add, remove or resize the \
             mapping it reads, and it observes no other process",
        ),
    ),
    (
        "crates/orch-cli/src/held_bootstrap.rs",
        Verdict::Production(
            "enumerates this process's own /proc/self/fd to discard inherited descriptor copies \
             before monitor and protocol duplicates exist; needs no host-wide scheduling",
        ),
    ),
    (
        "crates/orch-cli/src/serve/logger.rs",
        Verdict::Production("reads this process's own /proc/self/status for its log"),
    ),
    (
        "crates/orch-cli/tests/common/daemon.rs",
        Verdict::Scoped(
            "the process-table reads at :315,:319,:570,:574 filter by this \
             fixture's own pgid or socket directory, and the REGISTRY static at \
             :349 is keyed by unique temp roots, which its own comment states \
             concurrent tests never share",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_admission.rs",
        Verdict::Scoped(
            "every cell calls assert_only_own_clients, which counts only processes that run \
             from the cell's private hard link of the binary, or work in its sandbox's folders \
             (daemon_support/frontends.rs `Own`). The static SERIAL is inert under nextest",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_lifecycle.rs",
        Verdict::Scoped(
            "the process_table() read at :663 looks up its own daemon by pid \
             and walks that one process's ancestry; the two new_orch_of uses at \
             :487,:489 filter by this sandbox's private folders",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_lifecycle_nospawn.rs",
        Verdict::Scoped(
            "every process_table() comparison is filtered through the case's `Own` (its \
             private hard link of the binary, or its sandbox's folders), its client's pid and \
             group, or its own temporary directories. The static SERIAL is inert under nextest",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_nodaemon_matrix.rs",
        Verdict::Group(
            "its process observations are scene-scoped — assert_only_scene_clients, \
             assert_nothing_left, new_orch_in_scene, and the pid-membership \
             tests at :532,:549,:576-577,:594 — and each Scene gets fresh \
             tempdirs (daemon_support/mod.rs:47-63), so it needs no host-wide \
             exclusivity. What it does need is its own cells not overlapping: \
             :28-29 states the SERIAL mutex at :36 serialises cells within one \
             process, and nextest runs each cell in its own process, so the \
             group restores exactly that and nothing more",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_ownership_notice.rs",
        Verdict::Scoped(
            "the diagnostic at :140 reads only /proc/<pid>/stat for the fixture's direct \
             daemon child, using its PID while the fixture retains the Child handle",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_skew_two_binaries.rs",
        Verdict::Scoped(
            "the watch counts only processes that run from the pair's private hard links of \
             the two binaries, or work in its sandbox's folders (`Own`). The static LOCK is inert \
             under nextest; the build into the shared seam target is serialised by cargo's own \
             lock",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_support/frontends.rs",
        Verdict::Scoped(
            "shared helpers, not a test. The scoped ones filter by scene \
             identity or by one test's `Own` names and folders; the unscoped \
             new_orch is called only for pid membership, and \
             free_loopback_port at :472 releases the ephemeral port it returns \
             — both call-site rules below enforce who may use them",
        ),
    ),
    (
        "crates/orch-cli/tests/daemon_support/mod.rs",
        Verdict::Scoped(
            "defines process_table() (:525) and orch_processes() (:555); the \
             read it performs is filtered by the caller's own pgid",
        ),
    ),
    (
        "crates/orch-cli/tests/fixture_daemon.rs",
        Verdict::Scoped(
            "the process_table() read at :133 is filtered by this fixture's own \
             socket directory, a per-fixture tempdir",
        ),
    ),
    (
        "crates/orch-cli/tests/held_bootstrap.rs",
        Verdict::Scoped("reads /proc for the fixture's own process and the children it starts"),
    ),
    (
        "crates/orch-cli/tests/remote_peers.rs",
        Verdict::AlonePass(
            "`probe_reusable_peer_port()` probes a bounded loopback port window, \
             releases the listener and returns the address for a later bind. \
             A peer can rebind that address across a restart, retrying only a \
             confirmed collision until a deadline. A competing process can \
             still claim the released address. Observed \
             2026-11-24: qualification run 1 failed \
             s23b_sigterm_run_watch_while_offline_keeps_the_remote_run with \
             \"Address already in use\". The process-table reads here are \
             themselves pid-scoped (descendant_groups at :571 walks from a pid \
             this test spawned; the lsof and rss reads at :2581,:2934 name one \
             pid with -p); the port space is the hazard. It runs alone rather \
             than host-exclusive because the condition it was green under is \
             \"this binary alone, its own tests in parallel\": its tests then \
             race only each other for a port, as they did when cargo ran one \
             test binary at a time. Host-wide exclusivity would also be \
             correct but costs the sum of its 42 tests",
        ),
    ),
    (
        "crates/orch-cli/tests/stress_single_writer.rs",
        Verdict::Scoped(
            "every process-table use is scoped by std::process::id() \
             (:2027-2033,:2043-2056) or by this sandbox's short_dir; the filter \
             at :1091-1094 only builds a diagnostic message",
        ),
    ),
    (
        "crates/orch-cli/tests/t21_scaling/fixture.rs",
        Verdict::PerProcess(
            "ONE_AT_A_TIME serialises the tests of one `cargo test` process, because the \
             importer's work counters are process-global atomics and each measured import \
             resets them. Under nextest every test is its own process, so the lock never \
             contends and no other test binary shares the counters",
        ),
    ),
    (
        "crates/orch-cli/tests/token_eco_standalone_signal.rs",
        Verdict::Scoped("`ps -o stat= -p <pid>` at :229 for pids this test spawned"),
    ),
    (
        "crates/orch-cli/tests/tui_backend.rs",
        Verdict::PerProcess(
            "GLOBAL_CONFIG_TESTS at :35 guards nothing today: its own comment \
             says each project keeps its global.yml inside its own directory",
        ),
    ),
    (
        WATCH_SHUTDOWN,
        Verdict::Scoped(
            "the detached supervisor checks only its launcher's child PID (parent, executable \
             private fixture folder and own session), and reads its own thread's children for the \
             empty-start check and to reap adopted descendants. The fsync preload reads only \
             the fixture daemon's own descriptor to identify the held stage",
        ),
    ),
    (
        "crates/orch-cli/tests/yaml_bomb.rs",
        Verdict::Scoped("samples /proc/<its own daemon's pid>/status at :138"),
    ),
    (
        "crates/orch-core/src/test_support/process_group.rs",
        Verdict::Scoped("scans /proc at :44 but keeps only members of a caller-supplied pgid"),
    ),
    (
        R37_USAGE,
        Verdict::Scoped(
            "the synthetic Pi's one stream writer announces its PID inside this test's private \
             root. Only that PID is sampled, with its start identity retained until exit. The \
             local FIFO provides cooperative abort and the writer's timed read bounds abrupt \
             exit, without a host-wide process check or a signal by PID",
        ),
    ),
    (
        "crates/orch-engine/src/container.rs",
        Verdict::Scoped(
            "synthetic held-launch tests read only the native spawning thread's \
             children and that child's stat and proc entry; each fixture uses \
             a private temp root and copied bootstrap image, with no host-wide \
             process absence assertion or shared port",
        ),
    ),
    (
        "crates/orch-engine/src/container/assembly.rs",
        Verdict::Scoped(
            "fixture_root reads only the calling thread's own /proc/thread-self/status \
             for its effective UID before it creates a private 0700 temp root; no other \
             process is observed, and each test owns its root and database directory",
        ),
    ),
    (
        "crates/orch-engine/src/orchestrator/retry_diagnostics.rs",
        Verdict::Scoped(
            "only spool_descriptors reads /proc/self/fd at :535; it counts targets \
             directly under this fixture's unique temporary root AND with a \
             retry-read- filename prefix. assert_retry_descriptor_scope pins \
             that helper and rejects any additional observation in this file",
        ),
    ),
    (
        "crates/orch-infra/src/clock.rs",
        Verdict::Production(
            "Linux identity reads name the requested PID, never scan the process table; \
             boot UUID and uptime reads establish the elapsed-clock origin. Tests \
             observe their own PID and monotonic samples, not host-wide process counts",
        ),
    ),
    (
        JOINED_SAVED_OFF,
        Verdict::Scoped(
            "the saved-off restart test uses assembly's own-UID fixture_root and calls open +             three times on its private directory. Its one runtime builder site reaches +             the production boot UUID and uptime reads used for elapsed time",
        ),
    ),
    (
        JOINED_STOP,
        Verdict::Scoped(
            "stop, event-read, export and worker grace tests open only individual private \
             temporary directories. One stop test holds a checked build over its directory. \
             Both builder sites reach the production boot UUID and uptime reads used for elapsed time",
        ),
    ),
    (
        JOINED_SESSION,
        Verdict::Scoped(
            "the two joined owner-session tests, refusal/disconnect and bounded status, each \
             build once on their own private directory through the shared start helper. The \
             runtime reaches the production boot UUID and uptime reads used for elapsed time, \
             and peer credentials come from each fixture's own Unix socket pair",
        ),
    ),
    (
        JOINED_T19,
        Verdict::Scoped(
            "the three attention scenarios each call stopped_owner, which calls shared start \
             once on a private directory and reaches the production boot UUID and uptime reads",
        ),
    ),
    (
        JOINED_T22,
        Verdict::Scoped(
            "the scoped status facts test calls shared start once on a private directory, \
             reaching the production boot UUID and uptime reads. The pure wire test has no startup",
        ),
    ),
    (
        JOINED_IMPORT,
        Verdict::Scoped(
            "the resume fixture collects three importer children from legacy_runs with cleared \
             environments and private roots, two isolated Python children for its completion \
             trigger, and four read-only Python snapshots from completion. The one joined build \
             uses the private destination and reads the boot UUID and uptime for elapsed time",
        ),
    ),
    (
        "crates/orch-infra/src/import/event.rs",
        Verdict::Scoped(
            "the cfg(test) calibration child reads only this process's own \
             /proc/self/status (status() at :763, VmRSS and VmHWM) around trees it decodes \
             itself. It measures anything only when the integration-test parent \
             crates/orch-infra/tests/b1_calibration.rs starts it, one fresh process per \
             shape and one after another, with ORCH_E38_CALIBRATION_SHAPE set; started \
             bare by nextest it returns at once. The parent reads no /proc, so a neighbour \
             cannot be mistaken for the child's own memory. It is the file's only match",
        ),
    ),
    (
        "crates/orch-infra/src/process/gate/observation.rs",
        Verdict::PerProcess(
            "the REGISTRY the SERIAL at :315 serialises is a process-global \
             OnceLock (:52-53), so one process per test is strictly more \
             isolated than the lock was",
        ),
    ),
    (
        "crates/orch-infra/src/process/gate/tests.rs",
        Verdict::PerProcess("SCENARIOS at :13 serialises mutations of process-global spawn hooks"),
    ),
    (
        "crates/orch-infra/src/sqlite/backup/tests.rs",
        Verdict::Scoped(
            "cfg(test) backup fixtures wait for exact libtest re-execs using private temporary \
             directories and a cleared environment. The descriptor limit is set only in the \
             exec child of a Linux-only test, and that child, low_nofile_child, reads its own \
             /proc/self/limits to verify the bound, the one observation that \
             BACKUP_TESTS_OBSERVATIONS pins. No parent limit changes and no other processes \
             are observed.",
        ),
    ),
    (
        "crates/orch-infra/src/sqlite/storage/mod.rs",
        Verdict::Scoped(
            "ConstructionProbe::enter (cfg(test), cfg(linux)) at :842 reads this \
             process's own /proc/self/maps and keeps only the mapping that contains the \
             address of a local of the storage worker thread it runs on, to record that \
             thread's stack size. Only a probe the test passes in through StorageOptions \
             calls it, and ConstructionProbe is referenced nowhere else. Another test \
             process has its own maps, so it cannot change the answer. It is the file's \
             only match",
        ),
    ),
    (
        "crates/orch-infra/src/sqlite/test_support.rs",
        Verdict::PerProcess(
            "EXPORT_HOOKS is a process-local registry of one-shot export hooks, each keyed by \
             its test's own temporary data directory; it serialises no host-wide resource, so \
             separate nextest processes cannot lose required mutual exclusion",
        ),
    ),
    (
        "crates/orch-infra/src/sqlite/storage/restart.rs",
        Verdict::PerProcess(
            "STARTED is a process-local registry of weak DataDir ownership identities; \
             each test owns its temporary data directory, dead weak entries are pruned, \
             and nextest gives each test its own registry without shared host state",
        ),
    ),
    (
        "crates/orch-infra/src/process/held.rs",
        Verdict::Scoped(
            "the implementation opens its own image and cwd descriptors through \
             /proc/self/fd and reads one requested pid's stat/cwd plus the boot \
             identity; synthetic tests use private temp roots and copied images, \
             inspect only themselves or children they own (including fd/1), \
             and make no host-wide process absence assertion",
        ),
    ),
    (
        "crates/orch-infra/src/storage/fs_utils.rs",
        Verdict::PerProcess("process-global handle caches and the unit lock that guards them"),
    ),
    (
        "crates/orch-infra/src/storage/lock.rs",
        Verdict::PerProcess("a process-global advisory-lock table and the unit lock over it"),
    ),
    (
        NATIVE_STORAGE,
        Verdict::PerProcess(
            "The guard pins STARTED and NATIVE as the only two matches, both inside \
             `mod native`, which is cfg(any(test, feature = \"test-support\")) and so is \
             not in a product build: orch-infra declares test-support as a feature that \
             product dependencies never enable, and its one enabler, orch-engine's \
             [dev-dependencies], is a dev edge that `cargo xtask crate-graph` keeps off \
             the product graph. The only callers of FileStorage::native and \
             native_with_probe are the cfg(test) build_file_native in \
             orch-engine/src/container/assembly.rs and a cfg(test) fixture in \
             container.rs, and orch-infra's own cfg(test) native_restart_tests. Each \
             registry holds only Weak pointers (Weak<DataDir>, Weak<State>) compared by \
             identity or by the file_root of a live in-process State; dead entries are \
             pruned on every use. Nothing in `mod native` reads the environment, a \
             socket, a port, a pid or /proc, and the data directory each test opens is \
             its own tempdir under its own exclusive DataDir lock, so no state is shared \
             outside the process. Nextest gives each test its own process, so each \
             registry starts empty, and a neighbour can neither fill nor consume it: the \
             one-begin-per-lock and one-writer-per-root refusals depend only on \
             what this test itself held",
        ),
    ),
    (
        "crates/orch-infra/src/workspace/checked.rs",
        Verdict::Production(
            "the runtime project-lock registry is keyed by the held project root's \
             device and inode; it serialises this daemon's workspace operations, \
             not host-wide test observations or independent nextest processes",
        ),
    ),
    (
        "crates/orch-infra/tests/scripted_process_cleanup.rs",
        Verdict::Scoped(
            "the process-table rows at :38,:375 are filtered by this fixture's own pgid",
        ),
    ),
    (
        "crates/orch-infra/tests/source_budget.rs",
        Verdict::Scoped(
            "each case measures its own child's VmHWM under its own rlimit \
             (:42); the 30 s budget is a wall clock, which a loaded host can \
             miss and which is then diagnosed, never retried",
        ),
    ),
    (
        "crates/orch-infra/tests/token_eco_adapter_probe.rs",
        Verdict::PerProcess(
            "GATE at :521 guards an in-process hazard — a fork on another thread \
             inheriting a fresh pipe write end — which cannot cross processes",
        ),
    ),
    (
        "crates/orch-peer/src/native.rs",
        Verdict::Production(
            "STATUS_OWNERS at :278 guards native listener metadata ownership by \
             canonical status path within this process, not a host-wide observation. \
             Its unit test owns a fresh tempdir, and native_worker fixtures use \
             separate temp roots for _listener.json and bind directly to port 0; \
             nextest gives each test its own registry without shared fixture paths",
        ),
    ),
    (
        "xtask/src/gate/contention.rs",
        Verdict::Production(
            "the gate's own contention sampler: it is the code under test, and \
             the tests over it assert that foreign activity is *recorded*, not \
             that there is none",
        ),
    ),
    (
        "xtask/src/gate/report.rs",
        Verdict::Production("the gate's own marker diagnostics name lsof as a read-only hint"),
    ),
    (
        "xtask/src/gate/steps.rs",
        Verdict::Production("the gate's own direct-child lifecycle, which the fixtures drive"),
    ),
    (
        "xtask/src/gate/target.rs",
        Verdict::Production("the gate's own marker inspection text"),
    ),
    (
        "xtask/src/gate/target/qualification.rs",
        Verdict::Scoped("polls only the direct child PID in each matrix row's private fixture"),
    ),
    (
        "xtask/tests/gate_bootstrap.rs",
        Verdict::Scoped("asserts on pids this fixture started, in its own sandbox"),
    ),
    (
        "xtask/tests/gate_lease.rs",
        Verdict::Scoped(
            "every fixture gets its own XTASK_GATE_LEASE_DIR, its own synthetic \
             repository and CARGO_TARGET_DIR, and a /tmp scratch named by pid, \
             nanos and a counter; the process reads name pids it spawned",
        ),
    ),
    (
        "xtask/tests/gate_recovery.rs",
        Verdict::Scoped("the reads at :256,:287,:291 name pids this fixture started"),
    ),
];

/// Files whose test launch helpers need per-test classification:
/// `(file, indent of its tests, the call that starts one)`. R119 also has a
/// LEDGER row for its wait-channel observation. UNMATCHED_SPAWNERS must name
/// the test around every launch call, even when it was the file's last.
const UNMATCHED_SPAWNING_FILES: &[(&str, &str, &str)] = &[
    (R119_CONSENT, "", ".launch("),
    (PACK_WRITER, "", ".spawn("),
    (
        "crates/orch-infra/src/data_dir/stop_record.rs",
        "    ",
        "::crash_command(",
    ),
    (WRITER_STOP, "", "in_scenario_child("),
    (PROTECTED_CUTS, "", "Generation::spawn("),
    (
        "crates/orch-engine/tests/usage_accounting_absence.rs",
        "",
        "ClaudeAdapter::new(",
    ),
];

const PACK_WRITER: &str =
    "crates/orch-infra/src/data_dir/backup/restore/manifest/archive/pack/tests.rs";
const PACK_CHILD: &str = "Scoped: a cleared environment and a private temporary directory for each \
    child; only the exact publication child sets its own umask. The test bounds the wait, kills \
    only its own child on timeout and reaps it before cleanup.";
const PROTECTED_CUTS: &str = "crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/cascade_events/protected_recovery/cuts.rs";
const PROTECTED_CUTS_SCENARIO: &str = "Scoped: each generation re-executes this test binary with \
     an exact selector, a cleared environment and a private temporary root, bounds itself with \
     a watchdog, is waited for, and observes no other process";
const WRITER_STOP: &str = "crates/orch-infra/src/sqlite/writer/tests/stop.rs";
const R119_CONSENT: &str = "crates/orch-cli/tests/import_typed_consent.rs";
const OFFLINE_RECOVERY: (&str, &str, &str) = (
    "crates/orch-cli/tests/import_offline.rs",
    "written_agent_limit_recovery_finishes_after_an_early_and_a_late_stop",
    "Scoped: the offline CLI and SQLite trigger helper clear the environment, use the test's +     temporary paths, and are waited for with Command::output.",
);
const R119_CHILD: &str = "Scoped: Project::launch starts only the fixture-owned import CLI \
     with a cleared environment, private temporary paths, a PTY and process group. Each wait \
     is bounded and the fixture kills and reaps its own child on failure.";
const WRITER_SCENARIO: &str = "Scoped: in_scenario_child re-executes its own test binary with \
     an exact selector, a cleared environment and a private temporary root, bounds the wait, \
     kills and reaps the child, and observes no other process";

/// The tests of those files: `(file, test, why it needs no entry)`.
const UNMATCHED_SPAWNERS: &[(&str, &str, &str)] = &[
    (
        PACK_WRITER,
        "system_tar_lists_the_emitted_members_in_order",
        PACK_CHILD,
    ),
    (
        PACK_WRITER,
        "publication_survives_the_after_link_cut_and_preserves_mode_in_each_umask",
        PACK_CHILD,
    ),
    (
        R119_CONSENT,
        "an_explicitly_named_run_that_becomes_live_is_covered_without_a_second_question",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "fixed_phrase_restarts_after_unlock_and_covers_a_changed_named_pid_and_preapproval",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "wrong_partial_and_eof_answers_leave_the_source_unimported",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "interrupt_and_terminate_cancel_the_question",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "both_signals_exit_when_the_final_stdout_pipe_is_full",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "dry_run_redirection_and_hard_refusals_do_not_prompt",
        R119_CHILD,
    ),
    (R119_CONSENT, "yes_confirms_without_asking", R119_CHILD),
    (
        R119_CONSENT,
        "new_unnamed_local_remote_and_missing_names_refuse_the_second_pass",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "second_pass_rechecks_the_listener_and_destination",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "typed_consent_refuses_a_retargeted_alias_or_replaced_source_directory",
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "unfinished_resume_asks_again_after_releasing_the_retained_lock",
        R119_CHILD,
    ),
    (
        "crates/orch-infra/src/data_dir/stop_record.rs",
        "a_stop_record_is_whole_after_a_kill_at_each_step_of_its_publication",
        "Scoped: it re-executes its own test binary with an exact selector, a cleared \
     environment and a private temporary root, waits for each child with a bound, kills \
     and reaps one that outlives it, and observes no other process",
    ),
    (
        WRITER_STOP,
        "the_transaction_in_progress_commits_and_queued_work_is_not_run_after_the_drain_deadline",
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "queued_work_is_drained_before_the_deadline",
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "a_retried_commit_is_given_up_at_the_drain_deadline",
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "a_retried_begin_is_given_up_at_the_drain_deadline",
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "a_writer_still_running_at_the_bound_gives_no_proof_until_it_has_ended",
        WRITER_SCENARIO,
    ),
    (
        PROTECTED_CUTS,
        "a_crash_before_the_record_sync_loses_the_finish_and_startup_closes_the_run_as_gone",
        PROTECTED_CUTS_SCENARIO,
    ),
    (
        PROTECTED_CUTS,
        "a_synced_protected_finish_survives_each_cut_keeps_custody_and_settles_once_after_repair",
        PROTECTED_CUTS_SCENARIO,
    ),
    (
        "crates/orch-engine/tests/usage_accounting_absence.rs",
        "native_claude_finish_starts_no_version_probe_before_any_diagnostic",
        "Scoped: a native held launch of a private fake claude and then its version \
     diagnostic, both with a private PATH and HOME in a cleared environment under a \
     30-second bound; it observes no other process",
    ),
];

/// Helpers whose meaning is host-wide: a call to one sees every `orch` process
/// on the host, so its caller needs host-wide exclusivity.
const UNSCOPED: &[&str] = &[
    "assert_only_clients(",
    ".new_orch()",
    // A fresh emptiness assertion over the host-wide set, however it is spelt.
    "orch_processes(&process_table()).is_empty()",
];

/// Files that define or wrap the unscoped helpers rather than depending on
/// their host-wide meaning.
const UNSCOPED_DEFINITIONS: &[&str] = &[
    "crates/orch-cli/tests/daemon_support/frontends.rs",
    "crates/orch-cli/tests/daemon_support/mod.rs",
];

/// Callers of an unscoped helper that only test membership of a pid they
/// already know, which a neighbour's process cannot change.
const UNSCOPED_MEMBERSHIP_ONLY: &[&str] = &["crates/orch-cli/tests/daemon_nodaemon_matrix.rs"];

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

fn sources(root: &Path) -> Vec<(String, Vec<String>)> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<(String, Vec<String>)>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .expect("readable source directory")
            .map(|e| e.expect("source entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(base, &path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let relative = path
                    .strip_prefix(base)
                    .expect("inside the workspace")
                    .to_string_lossy()
                    .into_owned();
                if relative == SELF {
                    continue;
                }
                let text = fs::read_to_string(&path).expect("UTF-8 source");
                out.push((relative, text.lines().map(str::to_owned).collect()));
            }
        }
    }
    let mut out = Vec::new();
    for base in ["crates", "xtask"] {
        walk(root, &root.join(base), &mut out);
    }
    assert!(
        out.len() > 100,
        "source scan found only {} files",
        out.len()
    );
    out
}

/// A `static` item declaration that holds a lock. rustfmt may wrap it, so the
/// type is looked for in a small window rather than on the declaring line.
fn declares_guarded_static(lines: &[String], at: usize) -> bool {
    let line = lines[at].trim_start();
    let declares = line.starts_with("static ")
        || line.starts_with("pub static ")
        || (line.starts_with("pub(") && line.contains(") static "));
    if !declares {
        return false;
    }
    let window = lines[at..lines.len().min(at + 3)].join(" ");
    let declaration = window
        .split_once('=')
        .map_or_else(|| window.clone(), |(before, _)| before.to_owned());
    declaration.contains("Mutex") || declaration.contains("RwLock")
}

/// A read of the host's process table or of `/proc`. This codebase's own idiom
/// is `process_table()` and `orch_processes(`, so those count wherever they are
/// called, not only where they are defined.
fn reads_the_host(line: &str) -> bool {
    [
        "read_dir(\"/proc\")",
        "/bin/ps",
        "/usr/bin/ps",
        "Command::new(\"ps\")",
        "pgrep",
        "lsof",
        ".observe(writer_pid)",
        "process_table()",
        "orch_processes(",
        "\"/proc",
        "/proc/{",
    ]
    .iter()
    .any(|pattern| line.contains(pattern))
}

/// A bind of an ephemeral port whose listener is **not** kept: the address is
/// taken and released, so something rebinds it later and races the host for it.
/// A bind held in a binding reserves the port instead, which is safe.
fn releases_an_ephemeral_port(lines: &[String], at: usize) -> bool {
    let line = &lines[at];
    if !line.contains("bind(") || !(line.contains(":0\"") || line.contains(", 0)")) {
        return false;
    }
    let window = lines[at.saturating_sub(1)..=at].join(" ");
    !window.contains("let ")
}

fn hits(lines: &[String]) -> Vec<usize> {
    (0..lines.len())
        .filter(|&i| {
            declares_guarded_static(lines, i)
                || reads_the_host(&lines[i])
                || releases_an_ephemeral_port(lines, i)
        })
        .map(|i| i + 1)
        .collect()
}

const IMPORTED_R39: &str = "crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/cascade_events/replay/imported.rs";

const R37_USAGE: &str =
    "crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/interrupted_usage.rs";

/// Spawning tests of a file whose LEDGER row speaks only for its writer.
/// UNMATCHED_SPAWNERS takes files with no row and reads only `#[test] fn`:
/// `(file, test, why it needs no entry)`.
const LEDGERED_SPAWNERS: &[(&str, &str, &str)] = &[
    (
        R37_USAGE,
        "reported_terminal_outcomes_exit_one_file",
        HELD_OUTCOME_SCENARIO,
    ),
    (
        R37_USAGE,
        "reported_terminal_outcomes_exit_one_sqlite",
        HELD_OUTCOME_SCENARIO,
    ),
    (
        R37_USAGE,
        "reported_terminal_outcomes_signalled_file",
        HELD_OUTCOME_SCENARIO,
    ),
    (
        R37_USAGE,
        "reported_terminal_outcomes_signalled_sqlite",
        HELD_OUTCOME_SCENARIO,
    ),
];
const HELD_OUTCOME_SCENARIO: &str = "Scoped: each fixture row is one native held launch of a \
     private fake provider CLI with a private PATH and HOME in a cleared environment, reaped by \
     its original owner; a signalled child kills only itself and no other process is observed";

/// Spawning tests of [`LEFT_RUNS`]. The file matches no pattern, and
/// UNMATCHED_SPAWNERS reads only `#[test] fn`.
const LEFT_RUNS: &str =
    "crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator/expiry/tests/retention.rs";
const HELD_LEFT_RUN_TESTS: &[&str] = &[
    "e1_an_unresolved_agent_reap_keeps_its_line_through_expiry",
    "e2_an_unresolved_criterion_reap_keeps_its_line_through_expiry",
    "e3_r37_after_the_join_stores_the_line",
    "e4_the_newest_lines_are_stored_and_one_gap_names_the_rest",
    "e10_lines_after_a_failed_cancel_are_all_named",
    "an_abandoned_cancel_retires_the_left_run_before_its_holds_drop",
    "a_join_held_across_the_release_leaves_no_entry_on_sqlite",
    "a_join_held_across_the_release_leaves_no_entry_on_native_files",
    "a_cancel_whose_reply_is_lost_retires_the_left_run",
    "a_cancel_keeps_the_left_run_while_its_lease_may_stand",
    "a_lost_reply_over_a_replaced_lease_retires_only_the_old_run",
    "an_abandoned_cancel_of_an_unleased_task_retires_its_stale_run",
    "a_cancel_passes_over_the_stale_entry_of_an_earlier_run",
];
const HELD_LEFT_RUN_SCENARIO: &str = "Scoped: each case's shell child, and the synthetic npm of a \
     criterion case, start through the native held manager under a private temporary root; the \
     fixture observes only the PID of that child";

/// Keeps [`HELD_LEFT_RUN_TESTS`] equal to the tests that reach the launch, and
/// the observation on the fixture's own child.
fn assert_held_left_runs(lines: &[String]) {
    let observations: Vec<_> = lines
        .iter()
        .filter(|line| line.contains(".observe("))
        .map(|line| line.trim())
        .collect();
    assert_eq!(
        observations,
        ["while !matches!(runtime.deps.process.observe(pid), Ok(None)) {"],
        "{LEFT_RUNS}: {HELD_LEFT_RUN_SCENARIO}"
    );
    let reaches = |line: &String| {
        ["left_after(", "left_by_worker(", "through_expiry("]
            .iter()
            .any(|call| line.contains(call))
    };
    let mut launching = Vec::new();
    for (at, line) in lines.iter().enumerate() {
        if !line.starts_with("#[tokio::test") {
            continue;
        }
        let name = lines[at + 1]
            .strip_prefix("async fn ")
            .and_then(|header| header.strip_suffix("() {"))
            .unwrap_or_else(|| panic!("{LEFT_RUNS}:{}: a test header", at + 2));
        if lines[at + 2..]
            .iter()
            .take_while(|line| *line != "}")
            .any(reaches)
        {
            launching.push(name);
        }
    }
    assert_eq!(
        launching, HELD_LEFT_RUN_TESTS,
        "{LEFT_RUNS}: {HELD_LEFT_RUN_SCENARIO}"
    );
    for test in HELD_LEFT_RUN_TESTS {
        assert!(
            !CONFIG.contains(test),
            "{LEFT_RUNS}: {test} is Scoped, so .config/nextest.toml must not name it"
        );
    }
}

const WATCH_SHUTDOWN: &str = "crates/orch-cli/tests/watch_shutdown.rs";

// Pin the six observations this Scoped row covers so an added or changed
// detector hit in the same fixture still requires review.
const WATCH_SHUTDOWN_OBSERVATIONS: &[&str] = &[
    r#"with open(f"/proc/{pid}/status", "rb") as status:"#,
    r#"if not os.path.samefile(f"/proc/{pid}/exe", executable):"#,
    r#"if os.path.realpath(f"/proc/{pid}/cwd") != os.path.realpath(root):"#,
    r#"with open("/proc/thread-self/children", "rb") as children:"#,
    r#"with open("/proc/thread-self/children", "rb") as children:"#,
    r#"snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);"#,
];

const BACKUP_TESTS: &str = "crates/orch-infra/src/sqlite/backup/tests.rs";

// Pin the one observation this Scoped row covers, so that another one in the
// same file still requires review.
const BACKUP_TESTS_OBSERVATIONS: &[&str] =
    &[r#"let limits = fs::read_to_string("/proc/self/limits").unwrap();"#];

const NATIVE_STORAGE: &str = "crates/orch-infra/src/storage/v2.rs";
const JOINED_SAVED_OFF: &str = "crates/orch-engine/src/container/assembly/joined_dispatch_tests.rs";
const JOINED_SESSION: &str = "crates/orch-daemon/src/ops/authorization/joined_session_tests.rs";
const JOINED_STOP: &str = "crates/orch-engine/src/container/assembly/stop_tests.rs";
const JOINED_T19: &str = "crates/orch-daemon/src/ops/authorization/joined_session_tests/t19.rs";
const JOINED_T22: &str = "crates/orch-daemon/src/ops/authorization/joined_session_tests/t22/mod.rs";
const JOINED_IMPORT: &str = "crates/orch-cli/tests/import_full_family/consumer.rs";
const JOINED_IMPORT_TEST: &str =
    "a_resumed_import_is_read_by_the_joined_owner_with_dispatch_still_off";

// The assembly's readers are inventoried at their definitions. Check the
// indirect entry sites explicitly before attributing them to a Scoped row.
fn joined_runtime_observations(
    path: &str,
    lines: &[String],
    direct: &[usize],
    expected: &[(&str, usize)],
) -> Vec<usize> {
    assert!(
        direct.is_empty(),
        "{path}: unexpected direct isolation hits {direct:?}"
    );
    let mut found = Vec::new();
    for &(site, count) in expected {
        let sites: Vec<_> = lines
            .iter()
            .enumerate()
            .filter_map(|(n, line)| line.trim().contains(site).then_some(n + 1))
            .collect();
        assert_eq!(
            sites.len(),
            count,
            "{path}: changed observation site {site}"
        );
        found.extend(sites);
    }
    found
}

const NATIVE_STORAGE_CFG: &str = r#"#[cfg(any(test, feature = "test-support"))]"#;
const NATIVE_STORAGE_REGISTRIES: &[&str] = &[
    "    static STARTED: OnceLock<Mutex<Vec<Weak<DataDir>>>> = OnceLock::new();",
    "    static NATIVE: OnceLock<Mutex<Vec<Weak<State>>>> = OnceLock::new();",
];

fn assert_native_storage_registry_scope(lines: &[String], found: &[usize]) {
    let body_start = lines
        .windows(2)
        .position(|header| header[0] == NATIVE_STORAGE_CFG && header[1] == "mod native {")
        .expect(
            "the native registry cfg must remain #[cfg(any(test, feature = \"test-support\"))]",
        )
        + 2;
    // Pin rustfmt's top-level module boundary and direct-child declarations.
    let body_end = body_start
        + lines[body_start..]
            .iter()
            .position(|line| line == "}")
            .expect("the native registry module must have a top-level closing brace");
    let declarations: Vec<_> = found.iter().map(|&line| lines[line - 1].as_str()).collect();
    assert!(
        declarations == NATIVE_STORAGE_REGISTRIES
            && found
                .iter()
                .all(|&line| (body_start..body_end).contains(&(line - 1))),
        "{NATIVE_STORAGE}:{found:?}: only the reviewed STARTED and NATIVE declarations \
         inside the test-only native module are classified PerProcess"
    );
}

/// This Scoped row covers one observation, not every future read in the file.
/// Pin the helper's executable shape (ignoring whitespace), so predicates left
/// in a comment, bypassed by an early return, or changed from AND to OR cannot
/// keep the exemption alive. A changed helper needs a fresh scope assessment.
const RETRY_DIAGNOSTICS: &str = "crates/orch-engine/src/orchestrator/retry_diagnostics.rs";
const RETRY_DESCRIPTOR_HELPER: &str = r#"fn spool_descriptors(root: &std::path::Path) -> usize {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|path| {
                path.parent() == Some(root)
                    && path
                        .file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("retry-read-")
            })
            .count()
    }"#;

fn assert_retry_descriptor_scope(lines: &[String]) {
    let start = lines
        .iter()
        .position(|line| line.trim() == "fn spool_descriptors(root: &std::path::Path) -> usize {")
        .expect("the Scoped descriptor observation belongs to spool_descriptors");
    let end = (start..lines.len())
        .find(|&at| lines[at].trim() == "}")
        .expect("spool_descriptors has a closing brace");
    let helper = lines[start..=end].join("\n");
    let compact = |text: &str| text.split_whitespace().collect::<String>();
    assert_eq!(
        compact(&helper),
        compact(RETRY_DESCRIPTOR_HELPER),
        "the Scoped descriptor helper must retain its root AND filename confinement"
    );
    assert_eq!(
        hits(lines),
        vec![start + 2],
        "only the pinned /proc/self/fd read in spool_descriptors is classified Scoped"
    );
}

#[test]
fn retry_descriptor_scope_rejects_loss_of_either_confinement_predicate() {
    let source = fs::read_to_string(workspace().join(RETRY_DIAGNOSTICS)).unwrap();
    let lines = |text: &str| text.lines().map(str::to_owned).collect::<Vec<_>>();
    assert_retry_descriptor_scope(&lines(&source));
    for (why, mutant) in [
        (
            "root predicate removed",
            source.replacen("path.parent() == Some(root)", "true", 1),
        ),
        (
            "filename predicate removed",
            source.replacen(".starts_with(\"retry-read-\")", ".starts_with(\"\")", 1),
        ),
        (
            "either predicate suffices",
            source.replacen("&& path", "|| path", 1),
        ),
    ] {
        assert_ne!(mutant, source, "{why}");
        assert!(
            std::panic::catch_unwind(|| assert_retry_descriptor_scope(&lines(&mutant))).is_err(),
            "{why} must invalidate the Scoped row"
        );
    }
}

#[test]
fn retry_descriptor_scope_rejects_another_or_relocated_observation() {
    let source = fs::read_to_string(workspace().join(RETRY_DIAGNOSTICS)).unwrap();
    let lines = |text: &str| text.lines().map(str::to_owned).collect::<Vec<_>>();
    assert_retry_descriptor_scope(&lines(&source));
    for (why, mutant) in [
        (
            "another self observation",
            format!("{source}\nfn extra() {{ std::fs::read_dir(\"/proc/self/fd\"); }}\n"),
        ),
        (
            "another host observation",
            format!("{source}\nfn extra() {{ std::fs::read_dir(\"/proc\"); }}\n"),
        ),
        (
            "relocated read",
            source.replacen("std::fs::read_dir(\"/proc/self/fd\")", "elsewhere()", 1)
                + "\nfn elsewhere() { std::fs::read_dir(\"/proc/self/fd\"); }\n",
        ),
    ] {
        assert_ne!(mutant, source, "{why}");
        assert!(
            std::panic::catch_unwind(|| assert_retry_descriptor_scope(&lines(&mutant))).is_err(),
            "{why} must invalidate the Scoped row"
        );
    }
}

/// The pass split as the configuration defines it: for each profile that sets
/// a `default-filter`, the filter text and the binaries it names.
fn split() -> BTreeMap<String, (String, BTreeSet<String>)> {
    split_of(CONFIG)
}

fn split_of(config: &str) -> BTreeMap<String, (String, BTreeSet<String>)> {
    let mut out = BTreeMap::new();
    let mut profile: Option<String> = None;
    for raw in config.lines() {
        let line = raw.trim();
        if let Some(rest) = line.strip_prefix("[profile.") {
            profile = Some(
                rest.split_once(']')
                    .expect("a profile header is closed")
                    .0
                    .to_owned(),
            );
            continue;
        }
        // Only a profile table's own filter, never an override's.
        if line.starts_with('[') {
            profile = None;
            continue;
        }
        let Some(rest) = line.strip_prefix("default-filter = ") else {
            continue;
        };
        let name = profile
            .clone()
            .expect("a default-filter belongs to a profile table");
        let filter = rest.trim_matches('\'').to_owned();
        let inner = filter
            .split_once("binary(")
            .expect("a pass filter names its binaries with binary(...)")
            .1
            .split_once(')')
            .expect("binary(...) is closed")
            .0
            .trim_start_matches("/^(")
            .trim_end_matches(")$/");
        let binaries: BTreeSet<String> = inner.split('|').map(str::to_owned).collect();
        for binary in &binaries {
            assert!(
                !binary.is_empty() && binary.chars().all(|c| c.is_alphanumeric() || c == '_'),
                "unsupported binary spelling {binary:?} in the {name} pass filter"
            );
        }
        assert!(
            out.insert(name.clone(), (filter, binaries)).is_none(),
            "{name} sets default-filter twice"
        );
    }
    out
}

/// The binaries that run in a pass of their own, i.e. every profile's filter
/// but the first pass's.
fn alone_binaries() -> BTreeSet<String> {
    let split = split();
    split
        .iter()
        .filter(|(name, _)| *name != "default")
        .flat_map(|(_, (_, binaries))| binaries.clone())
        .collect()
}

/// Binary names an override names, by the kind of isolation it gives them.
fn configured() -> BTreeMap<&'static str, BTreeSet<String>> {
    let mut out: BTreeMap<&'static str, BTreeSet<String>> = BTreeMap::new();
    let mut filter: Option<&str> = None;
    for raw in CONFIG.lines() {
        let line = raw.trim();
        if let Some(rest) = line.strip_prefix("filter = ") {
            filter = Some(rest);
            continue;
        }
        let kind = if line.starts_with("threads-required") {
            "exclusive"
        } else if line.starts_with("test-group") {
            "group"
        } else {
            continue;
        };
        let expression = filter.take().expect("an override sets its filter first");
        let inner = expression
            .split_once("binary(")
            .expect("an override names its binaries with binary(...)")
            .1;
        // A filter that also names one test is a test-level entry: it does not
        // make its whole binary exclusive, and is recorded separately.
        let single = expression.split_once("test(=").map(|(_, rest)| {
            rest.split_once(')')
                .expect("test(=...) is closed")
                .0
                .to_owned()
        });
        let inner = inner
            .split_once(')')
            .expect("binary(...) is closed")
            .0
            .trim_start_matches("/^(")
            .trim_end_matches(")$/");
        for name in inner.split('|') {
            assert!(
                !name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_'),
                "unsupported binary spelling {name:?}; teach this guard the new form"
            );
            match (&single, kind) {
                (Some(test), "exclusive") => {
                    out.entry("exclusive-test")
                        .or_default()
                        .insert(format!("{name}::{test}"));
                }
                _ => {
                    out.entry(kind).or_default().insert(name.to_owned());
                }
            }
        }
    }
    // A group's threads must really be one: a group that lets two of its tests
    // run at once restores nothing.
    for group in CONFIG.split("[test-groups.").skip(1) {
        let body = group.split("\n[").next().expect("group body");
        assert!(
            body.contains("max-threads = 1"),
            "a test group must be max-threads = 1: {body}"
        );
    }
    assert!(
        out.contains_key("exclusive-test") && out.contains_key("group"),
        "the configuration lost one of its two isolation forms"
    );
    out
}

/// `crates/<package>/tests/<name>.rs` is the test binary `<name>`. Anything
/// deeper is a shared module and owns no binary of its own.
fn owning_binary(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("crates/")?;
    let (_, rest) = rest.split_once('/')?;
    let rest = rest.strip_prefix("tests/")?;
    (!rest.contains('/'))
        .then(|| rest.strip_suffix(".rs"))
        .flatten()
}

/// A spawning test of [`R37_USAGE`] that the file's LEDGER row does not speak
/// for, and that UNMATCHED_SPAWNERS cannot take: the file matches a pattern.
/// `(test, the call that starts its child, why it needs no entry)`.
const PRE_ACKNOWLEDGEMENT_SPAWNER: (&str, &str, &str) = (
    "a_cancel_before_the_acknowledgement_numbers_no_later_line",
    r#"run_with_attempts(kind, "pi", "pi", &body, 1, Interrupt::CancelEarly)"#,
    "Scoped: run_with_attempts starts the test's own shell child through the native held \
     manager with a sealed PATH under a private temporary root; the fixture requires that \
     child's reap proof and observes no other process",
);

/// Keeps [`PRE_ACKNOWLEDGEMENT_SPAWNER`] on the test that it names.
fn assert_pre_acknowledgement_spawner(lines: &[String]) {
    let (test, call, _) = PRE_ACKNOWLEDGEMENT_SPAWNER;
    let header = format!("async fn {test}() {{");
    let start = lines
        .windows(2)
        .position(|pair| pair[0] == "#[tokio::test]" && pair[1] == header)
        .unwrap_or_else(|| panic!("{R37_USAGE}: {test} is not a test there"));
    let calls = lines[start..]
        .iter()
        .take_while(|line| *line != "}")
        .filter(|line| line.contains(call))
        .count();
    assert_eq!(
        calls, 1,
        "{R37_USAGE}: {test} no longer makes its one launch, so its row is stale"
    );
    assert!(
        !CONFIG.contains(test),
        "{R37_USAGE}: {test} is Scoped, so .config/nextest.toml must not name it"
    );
}

#[test]
fn every_isolation_pattern_is_classified_and_the_configuration_matches() {
    let files = sources(&workspace());
    let ledger: BTreeMap<&str, Verdict> = LEDGER.iter().copied().collect();
    assert_eq!(ledger.len(), LEDGER.len(), "duplicate ledger row");
    let config = configured();
    let alone = alone_binaries();
    let mut seen: BTreeSet<&str> = BTreeSet::new();
    for (path, lines) in &files {
        if path == RETRY_DIAGNOSTICS {
            assert_retry_descriptor_scope(lines);
        }
        let mut found = hits(lines);
        if path == IMPORTED_R39 {
            let [start] = lines
                .iter()
                .enumerate()
                .filter_map(|(n, line)| {
                    (line.trim() == "let child = gated_processes()").then_some(n + 1)
                })
                .collect::<Vec<_>>()[..]
            else {
                panic!("{path}: expected one reviewed child launch");
            };
            assert_eq!(
                found
                    .iter()
                    .map(|line| lines[line - 1].trim())
                    .collect::<Vec<_>>(),
                [r#"let remaining: Vec<_> = fs::read_dir("/proc")"#],
                "{path}: only the fixture working-directory inventory is reviewed"
            );
            found.push(start);
        }
        if path == NATIVE_STORAGE {
            assert_native_storage_registry_scope(lines, &found);
        }
        if path == JOINED_SAVED_OFF {
            found = joined_runtime_observations(
                path,
                lines,
                &found,
                &[
                    ("fixture_root(", 1),
                    ("let runtime = open(", 3),
                    ("NativeRuntime::build(", 1),
                ],
            );
        }
        if path == JOINED_STOP {
            found = joined_runtime_observations(
                path,
                lines,
                &found,
                &[
                    ("open(root.path()).await", 12),
                    ("let runtime = open_with_worker(", 10),
                    ("NativeRuntime::build(", 1),
                    ("NativeRuntime::build_checked(", 1),
                ],
            );
        }
        if path == JOINED_SESSION {
            found = joined_runtime_observations(
                path,
                lines,
                &found,
                &[
                    ("exercise_session", 2),
                    ("exercise_bounded_status", 2),
                    ("exercise()", 1),
                    ("start(", 3),
                    ("NativeRuntime::build(", 1),
                ],
            );
        }
        if path == JOINED_T19 {
            found = joined_runtime_observations(
                path,
                lines,
                &found,
                &[
                    ("within(exercise_ten_minute_boundary)", 1),
                    ("within(exercise_cancelled_work)", 1),
                    ("within(exercise_unreadable_warning)", 1),
                    ("stopped_owner(", 4),
                    ("start(", 1),
                ],
            );
        }
        if path == JOINED_T22 {
            found = joined_runtime_observations(
                path,
                lines,
                &found,
                &[("within(exercise_status_facts)", 1), ("start(", 1)],
            );
        }
        if path == JOINED_IMPORT {
            let header = format!("async fn {JOINED_IMPORT_TEST}() {{");
            assert_eq!(
                lines
                    .windows(2)
                    .filter(|pair| pair[0] == "#[tokio::test]" && pair[1] == header)
                    .count(),
                1,
                "{path}: expected one {JOINED_IMPORT_TEST} test"
            );
            assert!(
                !CONFIG.contains(JOINED_IMPORT_TEST),
                "{path}: {JOINED_IMPORT_TEST} is Scoped"
            );
            found = joined_runtime_observations(
                path,
                lines,
                &found,
                &[
                    ("unfinished(", 1),
                    ("run(", 2),
                    ("all_rows(", 4),
                    ("NativeRuntime::build(", 1),
                ],
            );
        }
        if path == BACKUP_TESTS {
            let observations: Vec<_> = found.iter().map(|&line| lines[line - 1].trim()).collect();
            assert_eq!(
                observations, BACKUP_TESTS_OBSERVATIONS,
                "{path}:{found:?}: only the reviewed read of the exec child's own limits is classified"
            );
        }
        if path == R37_USAGE {
            let observations: Vec<_> = found.iter().map(|&line| lines[line - 1].trim()).collect();
            assert_eq!(
                observations,
                [".observe(writer_pid)", ".observe(writer_pid)"],
                "only the two reviewed samples of the fixture's own writer are classified"
            );
            assert_pre_acknowledgement_spawner(lines);
        }
        if path == WATCH_SHUTDOWN {
            let observations: Vec<_> = found.iter().map(|&line| lines[line - 1].trim()).collect();
            assert_eq!(
                observations, WATCH_SHUTDOWN_OBSERVATIONS,
                "{path}:{found:?}: only the six reviewed fixture-scoped observations are classified"
            );
        }
        if found.is_empty() {
            continue;
        }
        let Some(verdict) = ledger.get(path.as_str()) else {
            panic!(
                "{path}:{found:?} takes a process-global lock or reads the host process table, \
                 and nextest runs every test in its own process. Either name its test binary \
                 in .config/nextest.toml (threads-required for a host-wide observation, a \
                 max-threads = 1 test group for in-binary serialisation, or a pass of its \
                 own to run alone with its own tests in parallel) and add an Exclusive, \
                 Group or AlonePass row to LEDGER in {SELF} stating the hazard, or add a \
                 Scoped/PerProcess/Production row saying why it needs no entry."
            );
        };
        seen.insert(path.as_str());
        let (kind, hazard) = match verdict {
            Verdict::Exclusive(why) => ("exclusive", *why),
            Verdict::Group(why) => ("group", *why),
            Verdict::AlonePass(why) => ("alone", *why),
            Verdict::Scoped(_) | Verdict::PerProcess(_) | Verdict::Production(_) => continue,
        };
        // The hazard, not the lock: a row resting on an inert static would tell
        // the next reader that deleting it removes the need for the entry.
        assert!(
            hazard.len() > 40 && !hazard.contains("static SERIAL guards"),
            "{path}: an {kind} row must state the hazard it answers"
        );
        let binary = owning_binary(path).unwrap_or_else(|| {
            panic!("{path} is a shared module and cannot own a configuration entry")
        });
        if kind == "alone" {
            assert!(
                alone.contains(binary),
                "{path} is classified alone but .config/nextest.toml does not give {binary} \
                 a pass of its own"
            );
            // Running alone and being serialised are different answers; a
            // binary given both would pay for exclusivity it does not need.
            for other in ["exclusive", "group"] {
                assert!(
                    !config
                        .get(other)
                        .is_some_and(|names| names.contains(binary)),
                    "{binary} runs in its own pass and must not also be {other}"
                );
            }
            continue;
        }
        assert!(
            config[kind].contains(binary),
            "{path} is classified {kind} but .config/nextest.toml does not give {binary} \
             that isolation"
        );
    }
    let stale: Vec<_> = ledger.keys().filter(|path| !seen.contains(*path)).collect();
    assert!(
        stale.is_empty(),
        "stale LEDGER rows: these files no longer match any pattern, so the row is a lie: \
         {stale:?}"
    );
    // A binary given a pass of its own must be explained too, or the split
    // could quietly grow a binary nobody classified.
    for name in &alone {
        assert!(
            ledger.iter().any(|(path, verdict)| {
                owning_binary(path) == Some(name.as_str())
                    && matches!(verdict, Verdict::AlonePass(_))
            }),
            "{name} runs in a pass of its own but has no AlonePass LEDGER row explaining it"
        );
    }
    // Every configured binary must be in the ledger, so the configuration
    // cannot carry an entry nobody can explain.
    for (kind, names) in &config {
        // Test-level exclusive entries are explained by EXCLUSIVE_TESTS, which
        // the port-reuse test checks in both directions.
        if *kind == "exclusive-test" {
            continue;
        }
        for name in names {
            assert!(
                ledger.iter().any(|(path, verdict)| {
                    owning_binary(path) == Some(name.as_str())
                        && matches!(
                            (*kind, verdict),
                            ("exclusive", Verdict::Exclusive(_)) | ("group", Verdict::Group(_))
                        )
                }),
                "{kind} entry for {name} has no LEDGER row explaining it"
            );
        }
    }
}

#[test]
fn a_spawning_test_that_matches_no_pattern_is_named() {
    let files = sources(&workspace());
    let (path, test, reason) = OFFLINE_RECOVERY;
    let (_, lines) = files.iter().find(|(file, _)| file == path).unwrap();
    let source = lines.join("\n");
    let body_after = |header: &str| {
        source
            .split_once(header)
            .and_then(|(_, tail)| tail.split_once("\n}").map(|(body, _)| body))
            .unwrap_or_else(|| panic!("{path}: missing {header}"))
    };
    let recovery = body_after(&format!("#[test]\nfn {test}() {{"));
    for call in ["unfinished(", "stopped_at(", "run(", "command_at_home("] {
        assert!(recovery.contains(call), "{path}: {test} lost {call}");
    }
    let cli = body_after("\nfn command_at_home(");
    for site in [
        r#"Command::new(env!("CARGO_BIN_EXE_orch"))"#,
        ".env_clear()",
        r#".env("HOME", root.join("home"))"#,
        r#".env("TMPDIR", root)"#,
        r#".env("ORCH_SOCKET", root.join("socket"))"#,
        r#".args(["--json", "import", "--from"])"#,
        ".current_dir(root)",
    ] {
        assert!(cli.contains(site), "{path}: {reason} Missing {site}");
    }
    let sqlite = body_after("\nfn stopped_at(");
    for site in [
        r#"Command::new("/usr/bin/python3").env_clear()"#,
        r#".env("HOME", root.join("home")).env("TMPDIR", root)"#,
        ".arg(&database).arg(statement).output()",
    ] {
        assert!(sqlite.contains(site), "{path}: {reason} Missing {site}");
    }
    assert!(!CONFIG.contains(test), "{path}: {test} is Scoped");
    for (path, test, _) in UNMATCHED_SPAWNERS {
        assert!(
            UNMATCHED_SPAWNING_FILES
                .iter()
                .any(|(file, _, _)| file == path),
            "{path}: {test} has a row but the file is not in UNMATCHED_SPAWNING_FILES"
        );
    }
    for (path, indent, call) in UNMATCHED_SPAWNING_FILES {
        let (_, lines) = files
            .iter()
            .find(|(file, _)| file == path)
            .unwrap_or_else(|| panic!("{path} is gone"));
        let found = hits(lines);
        if *path == R119_CONSENT {
            let observations: Vec<_> = found.iter().map(|line| lines[line - 1].trim()).collect();
            assert_eq!(
                observations,
                [r#"let tasks = format!("/proc/{}/task", self.child.id());"#],
                "{path}: only the fixture child's thread wait channels are classified"
            );
        } else {
            assert!(
                found.is_empty(),
                "{path} now matches a pattern: classify it in LEDGER instead"
            );
        }
        let calls = |lines: &[String]| lines.iter().filter(|line| line.contains(call)).count();
        let mut named = BTreeMap::new();
        for (_, test, _) in UNMATCHED_SPAWNERS.iter().filter(|row| row.0 == *path) {
            let attribute = format!("{indent}#[test]");
            let header = format!("{indent}fn {test}() {{");
            let close = format!("{indent}}}");
            let start = lines
                .windows(2)
                .position(|pair| pair[0] == attribute && pair[1] == header)
                .unwrap_or_else(|| panic!("{path}: {test} is not a test there"));
            let length = lines[start..]
                .iter()
                .take_while(|line| **line != close)
                .count();
            let found = calls(&lines[start..start + length]);
            assert!(
                found > 0,
                "{path}: {test} no longer starts a process, so its row is stale"
            );
            assert!(
                named.insert(*test, found).is_none(),
                "{path}: {test} has two rows"
            );
            assert!(
                !CONFIG.contains(test),
                "{path}: {test} is Scoped, so .config/nextest.toml must not name it"
            );
        }
        assert_eq!(
            calls(lines),
            named.values().sum::<usize>(),
            "{path}: the test around every `{call}` must be in UNMATCHED_SPAWNERS, which names {named:?}"
        );
    }
    let (_, lines) = files
        .iter()
        .find(|(file, _)| file == LEFT_RUNS)
        .unwrap_or_else(|| panic!("{LEFT_RUNS} is gone"));
    assert_held_left_runs(lines);
    let pause_path = "crates/orch-engine/src/orchestrator/lifecycle_v2/pause/retention.rs";
    let (_, pause_cases) = files.iter().find(|(path, _)| path == pause_path).unwrap();
    let pause_launches = [
        "p1_pause_settles_selected_controls_before_release",
        "p3_pause_reselects_before_writing_anything",
        "p2_refused_second_settlement_preserves_both_leases_and_intake",
        "p7_abandoned_pause_retires_left_entries_before_shutdown",
        "p10_assembled_pause_holds_the_claim_gate_across_a_finish",
    ];
    // Scoped: each launch uses its own native held manager and temporary
    // project. The lifecycle shuts down before that project is reopened.
    let registered: Vec<_> = pause_cases
        .split(|line| line.starts_with("#[tokio::test]"))
        .filter(|body| body.iter().any(|line| line.contains("fixture.start(")))
        .map(|body| {
            body[0]
                .strip_prefix("async fn ")
                .and_then(|header| header.strip_suffix("() {"))
                .unwrap()
        })
        .collect();
    assert_eq!(registered, pause_launches, "{pause_path}");
    for test in pause_launches {
        assert!(!CONFIG.contains(test), "{pause_path}: {test} is Scoped");
    }
    for (path, test, _) in LEDGERED_SPAWNERS {
        let (_, lines) = files
            .iter()
            .find(|(file, _)| file == path)
            .unwrap_or_else(|| panic!("{path} is gone"));
        let header = format!("async fn {test}() {{");
        assert!(
            lines.windows(3).any(|w| w[0] == "#[tokio::test]"
                && w[1] == header
                && w[2].starts_with("    assert_reported_terminal_outcomes(")),
            "{path}: {test} no longer starts a process, so its row is stale"
        );
        assert!(
            !CONFIG.contains(test),
            "{path}: {test} is Scoped, so .config/nextest.toml must not name it"
        );
    }
}

#[test]
fn an_unscoped_process_table_helper_is_only_called_with_host_wide_exclusivity() {
    let files = sources(&workspace());
    let config = configured();
    let mut callers = 0;
    for (path, lines) in &files {
        if UNSCOPED_DEFINITIONS.contains(&path.as_str()) {
            continue;
        }
        let found: Vec<_> = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| UNSCOPED.iter().any(|helper| line.contains(helper)))
            .map(|(n, _)| n + 1)
            .collect();
        if found.is_empty() {
            continue;
        }
        callers += 1;
        if UNSCOPED_MEMBERSHIP_ONLY.contains(&path.as_str()) {
            continue;
        }
        let binary = owning_binary(path)
            .unwrap_or_else(|| panic!("{path}:{found:?} calls an unscoped helper from a module"));
        assert!(
            config
                .get("exclusive")
                .is_some_and(|names| names.contains(binary)),
            "{path}:{found:?} calls an unscoped process-table helper, which sees every orch \
             process on the host, but .config/nextest.toml does not give {binary} \
             threads-required = \"num-test-threads\""
        );
    }
    assert!(callers >= 1, "found no caller; scan is broken");
}

/// These three ran alone because they watched every `orch` on the host. They
/// run beside everything now, so they may find processes only through their
/// own test's names (`daemon_support/frontends.rs` `Own`).
#[test]
fn the_no_spawn_binaries_never_match_the_shared_orch_binary() {
    for name in [
        "daemon_admission",
        "daemon_lifecycle_nospawn",
        "daemon_skew_two_binaries",
    ] {
        let path = workspace().join(format!("crates/orch-cli/tests/{name}.rs"));
        let source = fs::read_to_string(&path).unwrap();
        for shared in ["orch_processes(", "CARGO_BIN_EXE_orch"] {
            assert!(
                !source.contains(shared),
                "{name} uses `{shared}`, which other tests' processes also match"
            );
        }
    }
}

#[test]
fn a_released_ephemeral_port_is_only_reused_with_host_wide_exclusivity() {
    let files = sources(&workspace());
    let config = configured();
    let exclusive_tests: BTreeMap<&str, &str> = EXCLUSIVE_TESTS.iter().copied().collect();
    let alone = alone_binaries();
    // Every test-level exclusive entry in the configuration is explained here,
    // and every entry here is in the configuration.
    let configured_tests = config.get("exclusive-test").cloned().unwrap_or_default();
    for (path, test) in EXCLUSIVE_TESTS {
        let binary = owning_binary(path).expect("a test-level entry names a binary");
        assert!(
            configured_tests.contains(&format!("{binary}::{test}")),
            "{path}: {test} is listed host-exclusive but the configuration does not give it \
             threads-required at test level"
        );
    }
    assert_eq!(
        configured_tests.len(),
        EXCLUSIVE_TESTS.len(),
        "a test-level exclusive entry in the configuration has no EXCLUSIVE_TESTS row: \
         {configured_tests:?}"
    );
    // And every caller of a release-and-reuse helper is covered one way or the
    // other. The helper's own file defines it and is exempt.
    let mut callers = 0;
    for (path, lines) in &files {
        if UNSCOPED_DEFINITIONS.contains(&path.as_str()) {
            continue;
        }
        let found: Vec<_> = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| PORT_REUSE_HELPERS.iter().any(|h| line.contains(h)))
            .map(|(n, _)| n + 1)
            .collect();
        if found.is_empty() {
            continue;
        }
        callers += 1;
        let binary = owning_binary(path)
            .unwrap_or_else(|| panic!("{path}:{found:?} reuses a released port from a module"));
        assert!(
            config
                .get("exclusive")
                .is_some_and(|names| names.contains(binary))
                || alone.contains(binary)
                || exclusive_tests.contains_key(path.as_str()),
            "{path}:{found:?} rebinds a released ephemeral port, which races every other \
             process on the host for it, but .config/nextest.toml neither makes {binary} \
             host-exclusive, nor gives it a pass of its own, nor makes the calling test \
             host-exclusive"
        );
    }
    assert!(callers >= 1, "found no caller; the helper scan is broken");
    // And the other direction: a binary in the alone pass must actually have
    // the hazard that earns it one, so the split cannot be used to quarantine
    // an ordinary flake.
    for binary in &alone {
        let (owner, lines) = files
            .iter()
            .find(|(path, _)| owning_binary(path) == Some(binary.as_str()))
            .unwrap_or_else(|| panic!("{binary} is in the alone pass but has no source file"));
        let hazard = (0..lines.len()).any(|i| releases_an_ephemeral_port(lines, i))
            || lines.iter().any(|line| {
                PORT_REUSE_HELPERS.iter().any(|h| line.contains(h))
                    || UNSCOPED.iter().any(|idiom| line.contains(idiom))
            });
        assert!(
            hazard,
            "{owner} is in the alone pass but calls no release-and-reuse port helper and \
             makes no unscoped host-wide observation: a pass of its own is not the remedy"
        );
    }
}

/// The configuration's tables, in order: `(header, body keys and values)`.
/// The preamble before the first header is the table named `""`.
fn tables(config: &str) -> Vec<(String, Vec<String>)> {
    let mut out: Vec<(String, Vec<String>)> = vec![(String::new(), Vec::new())];
    for raw in config.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            out.push((line.to_owned(), Vec::new()));
        } else {
            out.last_mut()
                .expect("a table to hold the line")
                .1
                .push(line.to_owned());
        }
    }
    out
}

/// Which tables may exist and which keys each may carry. With two profiles, a
/// whole-file string match proves nothing: `retries = 3` or a leak-timeout that
/// forgives leaks would satisfy every such check from inside `[profile.alone]`,
/// and the gate forces neither flag on the command line for the ambient run.
/// So the second profile may be nothing but `inherits` plus its half of the
/// split, and every other table is named here with the keys it may set.
fn assert_tables_are_pinned(config: &str) {
    for (header, body) in tables(config) {
        let allowed: &[&str] = match header.as_str() {
            "" => &["nextest-version"],
            "[profile.default]" => &[
                "retries",
                "fail-fast",
                "default-filter",
                "leak-timeout",
                "status-level",
                "final-status-level",
                "failure-output",
                "success-output",
            ],
            // Nothing but the inheritance and its half of the split: every
            // setting the first pass is judged by therefore applies to it too.
            "[profile.alone]" => &["inherits", "default-filter"],
            "[[profile.default.overrides]]" => {
                &["filter", "threads-required", "test-group", "priority"]
            }
            group if group.starts_with("[test-groups.") && group.ends_with(']') => &["max-threads"],
            other => panic!(
                "{other} is not a table this configuration may have: only \
                 [profile.default], [profile.alone], [[profile.default.overrides]] and \
                 [test-groups.*]. A second profile's overrides, or a third profile pulled \
                 in by `inherits`, would carry isolation rules no reader of this guard \
                 expects."
            ),
        };
        for line in &body {
            let key = line
                .split_once(" = ")
                .unwrap_or_else(|| panic!("{header}: {line} is not a `key = value` line"))
                .0;
            assert!(
                allowed.contains(&key),
                "{header} may not set {key}; it may set only {allowed:?}"
            );
        }
        if header == "[profile.alone]" {
            assert_eq!(
                body.len(),
                2,
                "[profile.alone] must be exactly `inherits` and its half of the split, not {body:?}"
            );
            assert!(
                body.contains(&"inherits = \"default\"".to_owned()),
                "[profile.alone] must inherit the first pass's settings, not restate them: {body:?}"
            );
        }
    }
}

#[test]
fn the_configuration_keeps_the_standing_rules() {
    let settings: String = CONFIG
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .map(|line| format!("{line}\n"))
        .collect();
    // Every whole-file check below is only sound because this pins where a
    // setting may live: see `assert_tables_are_pinned`.
    assert_tables_are_pinned(CONFIG);
    assert!(settings.contains("retries = 0"), "retries must stay 0");
    assert!(
        !settings.contains("terminate-after"),
        "no timeout may terminate a test: a hang must stay a hang"
    );
    // A leak may be reported, never forgiven: nextest kills nothing for it, so
    // failing on one cannot mask a hang.
    assert!(
        !settings.contains("leak-timeout")
            || settings.contains("leak-timeout = { period = \"1s\", result = \"fail\" }"),
        "a leak-timeout must fail the leaking test, never downgrade it"
    );
    // A default filter may exist only as the pass split, and only as two
    // complementary halves: anything else would drop tests from the inventory.
    // The gate judges the union of the passes against an unfiltered listing, so
    // a test the split loses has no result and refuses the run — but that is a
    // run-time refusal, and this is the design rule.
    assert_split_is_complementary(CONFIG);
    assert!(
        settings.contains("nextest-version = { required = \"0.9.152\" }"),
        "the configuration must refuse an older runner than the pin"
    );
    // The pass-path canary tests rest on a passing test's output staying out
    // of the evidence. The gate also forces this on the command line.
    assert!(
        settings.contains("success-output = \"never\""),
        "a passing test's output must stay out of the evidence"
    );
    // A setup or wrapper script can replace the command that runs the tests,
    // and an experimental feature can change what the stream means. Neither
    // belongs in a file the gate trusts to describe isolation only.
    for forbidden in ["scripts", "experimental"] {
        assert!(
            !settings.contains(forbidden),
            "{forbidden} may not appear in the runner configuration: it can \
             replace or reshape the test invocation the gate judges"
        );
    }
}

/// A `default-filter` may exist only as the pass split, and only as two
/// complementary halves: anything else would drop tests from the inventory. The
/// gate judges the union of the passes against an unfiltered listing, so a test
/// the split loses has no result and refuses the run — but that is a run-time
/// refusal, and this is the design rule.
fn assert_split_is_complementary(config: &str) {
    let settings: String = config
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .map(|line| format!("{line}\n"))
        .collect();
    let split = split_of(config);
    assert_eq!(
        settings.matches("default-filter").count(),
        split.len(),
        "a default-filter outside a profile table is not the pass split"
    );
    assert_eq!(split.len(), 2, "the split is exactly two passes: {split:?}");
    let first = split.get("default").expect("a first pass");
    let rest = split.get("alone").expect("a second pass");
    // The complement is checked as text, so the alone pass's filter has to be a
    // single `binary(...)` atom: `not A & B` parses as `(not A) & B`, so a
    // conjunction here would make `not <filter>` a different set from the
    // complement of `<filter>` and leave tests in neither pass.
    assert!(
        is_binary_atom(&rest.0),
        "the alone pass's filter must be a single binary(...) atom, not {:?}: \
         only then is `not <filter>` its exact complement",
        rest.0
    );
    assert_eq!(
        first.0,
        format!("not {}", rest.0),
        "the two passes' filters must be exact complements, so no test is in neither or both"
    );
    assert_eq!(
        first.1, rest.1,
        "the complements must name the same binaries"
    );
}

/// One `binary(...)` predicate and nothing else: the whole string is the atom,
/// with its parentheses balanced.
fn is_binary_atom(filter: &str) -> bool {
    let Some(inner) = filter.strip_prefix("binary(") else {
        return false;
    };
    let mut depth = 1usize;
    for (at, c) in inner.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    // The closing parenthesis must be the last character, or
                    // something follows the atom.
                    return at + 1 == inner.len();
                }
            }
            _ => {}
        }
    }
    false
}

/// A split that leaves a test out of both passes, or puts one in both, must be
/// rejected here and not left to the gate's union check at run time.
#[test]
fn a_split_that_is_not_a_partition_is_rejected() {
    assert_split_is_complementary(CONFIG);
    for mutant in [
        // Both passes would run remote_peers.
        CONFIG.replacen("not binary(remote_peers)", "binary(remote_peers)", 1),
        // Neither pass would: the first excludes it, the second names another.
        CONFIG.replacen("'binary(remote_peers)'", "'binary(daemon_admission)'", 1),
        // A third filter, which the two-pass gate would never run.
        CONFIG.replacen(
            "[profile.alone]",
            "[profile.third]\ndefault-filter = 'binary(daemon_admission)'\n\n[profile.alone]",
            1,
        ),
        // The split dropped altogether, leaving a filter that only subtracts.
        CONFIG.replacen("default-filter = 'binary(remote_peers)'\n", "", 1),
        // A conjunction in the alone pass: `not A & B` is `(not A) & B`, so
        // `not` of this text is not its complement and tests fall in neither
        // pass, even though both halves still mention the same binary.
        CONFIG.replacen(
            "default-filter = 'binary(remote_peers)'",
            "default-filter = 'binary(remote_peers) & test(=s23b_sigterm_run_watch_while_offline_keeps_the_remote_run)'",
            1,
        ),
    ] {
        assert_ne!(mutant, CONFIG);
        assert!(
            std::panic::catch_unwind(|| assert_split_is_complementary(&mutant)).is_err(),
            "a split that is not a partition must be rejected:\n{mutant}"
        );
    }
}

/// With two profiles, a setting in the wrong one escapes every whole-file
/// check. These are the four ways that happens, and each must be rejected by
/// the table whitelist rather than by anyone noticing.
#[test]
fn a_setting_in_the_second_profile_or_a_third_table_is_rejected() {
    assert_tables_are_pinned(CONFIG);
    for (why, mutant) in [
        // nextest honours a per-profile leak-timeout, so this would let the
        // alone pass forgive a leak. The gate forces no leak-timeout flag.
        (
            "a leak-timeout that forgives leaks, in the second profile",
            CONFIG.replacen(
                "[profile.alone]\ninherits = \"default\"",
                "[profile.alone]\ninherits = \"default\"\nleak-timeout = { period = \"1s\", result = \"pass\" }",
                1,
            ),
        ),
        // The gate forces --retries 0 on both passes, but the ambient CI job
        // does not, so this would retry there.
        (
            "retries in the second profile",
            CONFIG.replacen(
                "[profile.alone]\ninherits = \"default\"",
                "[profile.alone]\ninherits = \"default\"\nretries = 3",
                1,
            ),
        ),
        // Overrides under the second profile: the first pass would then run
        // without the exclusivity its three binaries need.
        (
            "the exclusive overrides moved to the second profile",
            CONFIG.replace("[[profile.default.overrides]]", "[[profile.alone.overrides]]"),
        ),
        // A third profile is never run, but `inherits` makes it reachable and
        // a reader would take its rules for the suite's.
        (
            "a third profile",
            CONFIG.replacen(
                "[profile.alone]",
                "[profile.third]\ninherits = \"alone\"\nretries = 5\n\n[profile.alone]",
                1,
            ),
        ),
    ] {
        assert_ne!(mutant, CONFIG, "{why}");
        assert!(
            std::panic::catch_unwind(|| assert_tables_are_pinned(&mutant)).is_err(),
            "{why} must be rejected:\n{mutant}"
        );
    }
}

/// The split is defined once, in `.config/nextest.toml`. Its two other readers
/// — the gate and the ambient CI job — must run exactly the passes it defines,
/// in the same order, or one of them would silently judge a different suite.
#[test]
fn the_gate_and_the_ambient_job_run_exactly_the_configured_passes() {
    let configured = split();
    let profiles: Vec<&str> = configured.keys().map(String::as_str).collect();
    // The gate's list, in order, parsed from the constant it runs from.
    let line = GATE
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix("pub(super) const PROFILES: &[&str] = &[")
        })
        .expect("the gate declares its passes in one place");
    let gate: Vec<String> = line
        .trim_end_matches("];")
        .split(',')
        .map(|name| name.trim().trim_matches('"').to_owned())
        .filter(|name| !name.is_empty())
        .collect();
    // `default` first: the other passes run alone, so they must come after the
    // pass that runs everything else.
    assert_eq!(
        gate,
        vec!["default".to_owned(), "alone".to_owned()],
        "the gate must run the configured passes, default first"
    );
    assert_eq!(
        gate.iter().map(String::as_str).collect::<BTreeSet<_>>(),
        profiles.iter().copied().collect::<BTreeSet<_>>(),
        "the gate and .config/nextest.toml disagree about which passes exist"
    );
    // The ambient job runs the same passes, in the same order, and no unsplit
    // run beside them.
    let ambient: Vec<String> = CI
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .filter_map(|l| l.split_once("cargo nextest run"))
        .map(|(_, rest)| {
            rest.split_whitespace()
                .skip_while(|word| *word != "--profile")
                .nth(1)
                .unwrap_or("<unsplit>")
                .to_owned()
        })
        .collect();
    assert_eq!(
        ambient, gate,
        "the ambient CI job must run the configured passes, in order, and nothing else"
    );
    // The gate's own listing must be unfiltered, or the expected set would be
    // one pass's half and the union check would prove nothing. Both the
    // constant and the one command that has to carry it: declaring it and not
    // passing it would leave the expected set filtered.
    assert!(
        GATE.contains("pub(super) const UNFILTERED: &str = \"--ignore-default-filter\";"),
        "the gate must take its expected set from an unfiltered listing"
    );
    // Every pass is built by the one command inside the loop over the gate's
    // profile list, so the flags that cannot be left to the configuration are
    // on all of them by construction. A second `nextest run` built elsewhere
    // would escape that, and so would a flag moved out of it.
    assert_eq!(
        SUITE.matches("\"nextest\", \"run\"").count(),
        1,
        "the gate must build its `nextest run` in exactly one place"
    );
    let run = SUITE
        .split_once("for profile in nextest::PROFILES")
        .expect("the gate builds one run per configured pass, in one place")
        .1;
    let run = &run[..run
        .find("\"nextest\", \"list\"")
        .expect("the listing follows the passes")];
    // Whitespace-normalised, so a reformat cannot break this and a renamed or
    // dropped flag still can.
    let run: String = run.split_whitespace().collect::<Vec<_>>().join(" ");
    for forced in [
        "\"--profile\", profile,",
        "\"--retries\", \"0\",",
        "\"--no-tests\", \"fail\",",
        "\"--success-output\", \"never\",",
        "\"--status-level\", \"all\",",
        "\"--user-config-file\", \"none\",",
        "\"--config-file\",",
    ] {
        assert!(
            run.contains(forced),
            "every pass must force {forced:?} on the command line, not inherit it"
        );
    }
    let listing = SUITE
        .split_once("\"nextest\", \"list\"")
        .expect("the gate lists the workspace once")
        .1;
    let listing = &listing[..listing
        .find("\"--message-format\"")
        .expect("the listing asks for a machine-readable format")];
    assert!(
        listing.contains("nextest::UNFILTERED"),
        "the gate's `nextest list` must pass UNFILTERED, or the expected set is one pass's half"
    );
}

/// The detector has to see this codebase's own idioms, not only the shapes it
/// was first written against. Every line here escaped an earlier version.
#[test]
fn the_detector_sees_the_idioms_that_escaped_it() {
    for line in [
        "    assert!(orch_processes(&process_table()).is_empty());",
        "    let table = process_table();",
        "    let out = Command::new(\"ps\").args([\"-axo\", \"pid=\"]).output();",
        "    let out = Command::new(\"/bin/ps\").output();",
        "    let found = pgrep_orch();",
        "    let entries = std::fs::read_dir(\"/proc\")?;",
    ] {
        assert!(reads_the_host(line), "missed a host-wide read: {line}");
    }
    assert!(
        !reads_the_host("    let mut counter = 0; // nothing host-wide here"),
        "false positive on ordinary code"
    );
    // A rustfmt-wrapped static declaration counts; a `&'static` field and a
    // lock-free static do not.
    let wrapped: Vec<String> = [
        "static GATE: std::sync::LazyLock<tokio::sync::RwLock<()>> =",
        "    std::sync::LazyLock::new(|| tokio::sync::RwLock::new(()));",
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    assert!(
        declares_guarded_static(&wrapped, 0),
        "missed a wrapped static"
    );
    for line in [
        "    resolved_command: Mutex<&'static str>,",
        "static COUNT: AtomicU64 = AtomicU64::new(0);",
    ] {
        let one: Vec<String> = [line.to_owned()].into();
        assert!(
            !declares_guarded_static(&one, 0),
            "false positive on: {line}"
        );
    }
    // The unscoped call-site rule must see a fresh emptiness assertion too.
    assert!(
        UNSCOPED
            .iter()
            .any(|h| "assert!(orch_processes(&process_table()).is_empty());".contains(h)),
        "the unscoped list must cover a bare host-wide emptiness assertion"
    );
}

#[test]
fn holder_matrices_use_default_scheduling() {
    for (header, body) in tables(CONFIG) {
        assert!(
            !header.ends_with(".overrides]]")
                || body
                    .iter()
                    .all(|line| !line.contains("production_holder_commands_and_discriminators")),
            "holder matrices share the default nextest slots: {body:?}"
        );
    }
}
