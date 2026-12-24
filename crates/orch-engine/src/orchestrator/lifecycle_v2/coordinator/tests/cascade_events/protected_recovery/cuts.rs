//! The protected refusal and the finish spool across real process exits.
//!
//! Each generation is this test binary run again over one private root, with a
//! preloaded witness of the spool's syncs. The parent reads the stores cold
//! between generations, before anything may change them.

use super::*;
use crate::container::restart_authority::Authority;
use crate::orchestrator::lifecycle_v2::assembly::recovery_fixture as stores;
use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
use orch_core::process::{
    HeldChild, HeldSpawn, IdentifiedStop, ProcessIdentity, ProcessStart, SpawnReservation,
};
use std::{
    os::unix::process::ExitStatusExt as _,
    process::{Command, Output, Stdio},
};

const PROTECTED: Ids = Ids {
    run: "run_protected",
    task: "tsk_protected",
    agent: "agt_protected",
    dependent: Some("tsk_protected_next"),
};
/// An earlier generation's run that R41 can judge on its own.
const OTHER: Ids = Ids {
    run: "run_other",
    task: "tsk_other",
    agent: "agt_other",
    dependent: None,
};
/// Above Linux's `pid_max`: no process has it.
const GONE_PID: u32 = 4_999_999;
const ERROR: &str = "synthetic failure behind a protected refusal";
const WITNESS: &str = include_str!("sync_witness.c");
const SIGABRT: i32 = 6;
const SIGKILL: i32 = 9;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    /// The generation that spawned the run submits its finish.
    Submit,
    /// A later generation starts with R41.
    Start,
}

/// Where a generation's process is cut, if anywhere.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Cut {
    None,
    /// Before the finish record's own sync.
    BeforeSync,
    /// Published and synced, not yet submitted.
    BeforeClassification,
    /// Classified by the replay, R41 not yet written.
    BeforeR41,
    /// Settled, not yet acknowledged.
    BeforeAck,
    /// Not a cut: the last generation also makes the eligible claims.
    Claim,
}

impl Cut {
    const ALL: [Self; 6] = [
        Self::None,
        Self::BeforeSync,
        Self::BeforeClassification,
        Self::BeforeR41,
        Self::BeforeAck,
        Self::Claim,
    ];
}

struct Scene {
    _dir: tempfile::TempDir,
    root: PathBuf,
    kind: &'static str,
    test: &'static str,
    library: PathBuf,
}

impl Scene {
    fn new(kind: &'static str, test: &'static str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        for part in ["home", "tmp", "ws/.orchestry"] {
            std::fs::create_dir_all(root.join(part)).unwrap();
        }
        let library = compile_witness(&root);
        Self {
            _dir: dir,
            root,
            kind,
            test,
            library,
        }
    }

    fn spool_data(&self) -> PathBuf {
        self.root.join("spool-data")
    }

    /// The witness lines since the last call.
    fn take_witness(&self) -> Vec<Vec<String>> {
        let log = self.root.join("witness.log");
        let text = std::fs::read_to_string(&log).unwrap_or_default();
        let _ = std::fs::remove_file(&log);
        text.lines()
            .map(|line| line.split('\t').map(str::to_owned).collect())
            .collect()
    }

    /// The copy the witness kept when it saw this inode synced.
    fn synced_copy(&self, inode: &str) -> Vec<u8> {
        std::fs::read(self.root.join(format!("witness.log.{inode}"))).unwrap()
    }
}

fn compile_witness(dir: &Path) -> PathBuf {
    let source = dir.join("sync-witness.c");
    std::fs::write(&source, WITNESS).unwrap();
    let library = dir.join("sync-witness.so");
    // Keep compiler and linker configuration inside this synthetic fixture.
    let compiled = Command::new("/usr/bin/cc")
        .env_clear()
        .current_dir(dir)
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", dir)
        .env("TMPDIR", dir)
        .stdin(Stdio::null())
        .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror"])
        .arg(&source)
        .args(["-ldl", "-o"])
        .arg(&library)
        .output()
        .expect("the physical sync witness requires cc");
    assert!(compiled.status.success(), "{compiled:?}");
    library
}

struct Generation;

impl Generation {
    fn spawn(scene: &Scene, role: Role, faulty: bool, cut: Cut) -> Output {
        let module = module_path!().split_once("::").unwrap().1;
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", &format!("{module}::{}", scene.test)])
            .args(["--nocapture", "--test-threads=1"])
            .env_clear()
            .current_dir(&scene.root)
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", scene.root.join("home"))
            .env("TMPDIR", scene.root.join("tmp"))
            .env("LD_PRELOAD", &scene.library)
            .env("T13_SYNC_ROOT", scene.spool_data())
            .env("T13_SYNC_LOG", scene.root.join("witness.log"))
            .env("T13_ROOT", &scene.root)
            .env("T13_KIND", scene.kind)
            .env(
                "T13_ROLE",
                if role == Role::Submit {
                    "submit"
                } else {
                    "start"
                },
            )
            .env("T13_FAULT", if faulty { "1" } else { "0" })
            .env("T13_CUT", (cut as u8).to_string())
            .stdin(Stdio::null());
        if cut == Cut::BeforeSync {
            command.env("T13_KILL_BEFORE_SYNC", "1");
        }
        command.output().unwrap()
    }
}

fn assert_cut(output: &Output, signal: i32) {
    assert_eq!(
        output.status.signal(),
        Some(signal),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The generation ran to its end; returns how often it submitted the
/// protected run's finish. A wrong selector would run no test and write nothing.
fn submissions(scene: &Scene, output: &Output) -> usize {
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let done = scene.root.join("done");
    let count = std::fs::read_to_string(&done).unwrap().parse().unwrap();
    std::fs::remove_file(done).unwrap();
    count
}

fn block<T>(work: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(work)
}

struct Store {
    authority: Arc<Authority>,
    storage: Arc<dyn Storage>,
    sqlite: Option<Arc<SqliteStorage>>,
}

/// A new restart session over the files; it writes no owned row.
async fn open_store(root: &Path, kind: &str) -> Store {
    let data = stores::reacquired(&root.join("data")).await;
    let (authority, sqlite) = if kind == "sqlite" {
        let (sql, _controls) = stores::sqlite(&data);
        let authority = Authority::begin(sql.clone(), caller()).await.unwrap();
        (authority, Some(sql))
    } else {
        (stores::file(&data, caller()).await, None)
    };
    let storage = authority.storage(&caller()).unwrap();
    Store {
        authority: Arc::new(authority),
        storage,
        sqlite,
    }
}

async fn close(store: Store) {
    let Store {
        authority,
        storage,
        sqlite,
    } = store;
    drop((authority, storage));
    if let Some(sql) = sqlite {
        sql.close().await.unwrap();
    }
}

#[derive(Debug, PartialEq)]
struct Cold {
    protected: Owned,
    other: Owned,
    totals: ProjectTotals,
    finish_files: Vec<String>,
}

fn cold(scene: &Scene) -> Cold {
    block(async {
        let store = open_store(&scene.root, scene.kind).await;
        let cold = Cold {
            protected: owned(store.storage.as_ref(), PROTECTED).await,
            other: owned(store.storage.as_ref(), OTHER).await,
            totals: totals(store.storage.as_ref()).await,
            finish_files: finish_names(&scene.spool_data()),
        };
        close(store).await;
        cold
    })
}

/// The finish this fixture's run reports, under a lease read from the store.
async fn finish_record(lineage: String, epoch: u64) -> FinishRecord {
    let template = Fixture::new("memory").await;
    let mut record = disposal_record_for(
        template.storage.as_ref(),
        "p",
        PROTECTED.run,
        PROTECTED.task,
        PROTECTED.agent,
    )
    .await;
    shape(&mut record, ERROR);
    record.lineage = lineage;
    record.epoch = epoch;
    record
}

/// The checked file under this exact project, run, lineage, epoch and content.
fn published_exactly(scene: &Scene, before: &Cold) -> bool {
    let lease = before.protected.lease.clone().unwrap();
    block(async {
        let record = finish_record(lease.lineage, lease.epoch).await;
        let data = stores::reacquired(&scene.spool_data()).await;
        let spool = crate::container::finish_spool::open(data).await.unwrap();
        spool.select_exact(record).await.unwrap().is_some()
    })
}

fn seed(scene: &Scene) {
    block(async {
        // Creates the spool's directories before any generation is witnessed.
        let data = stores::reacquired(&scene.spool_data()).await;
        drop(crate::container::finish_spool::open(data).await.unwrap());
        let store = open_store(&scene.root, scene.kind).await;
        let storage = store.storage.as_ref();
        seed_run(storage, PROTECTED, ERROR).await;
        seed_run(storage, OTHER, "synthetic independent run").await;
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Run, OTHER.run)?.expect("seeded run");
                let Entity::Run(mut run) = row.entity else {
                    unreachable!("a run row")
                };
                run.pid = Some(GONE_PID);
                run.process_start = Some("synthetic-start-1".into());
                unit.update(Entity::Run(run), row.revision).map(|_| ())
            })
            .await
            .unwrap();
        seed_candidates(storage).await;
        close(store).await;
    });
}

/// R41 asks for the independent run's process here, after the replay has
/// classified the finish and before it writes that run.
struct ExitAtObservation {
    inner: Arc<dyn HeldProcessManager>,
    faults: Arc<Faults>,
    classified: PathBuf,
}

#[async_trait::async_trait]
impl HeldProcessManager for ExitAtObservation {
    async fn spawn_held(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        self.inner.spawn_held(admission, request).await
    }

    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        if pid == GONE_PID {
            let submitted = self.faults.submitted(PROTECTED.run);
            std::fs::write(&self.classified, submitted.to_string()).unwrap();
            std::process::abort();
        }
        self.inner.observe(pid)
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        self.inner.stop_identified(identity, grace).await
    }
}

/// True in a generation's own process, after it has run to its end.
fn ran_as_generation() -> bool {
    let Some(root) = std::env::var_os("T13_ROOT").map(PathBuf::from) else {
        return false;
    };
    // A generation that hangs must not hang its parent.
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(120));
        std::process::exit(3);
    });
    let var = |name: &str| std::env::var(name).unwrap();
    let cut = Cut::ALL[var("T13_CUT").parse::<usize>().unwrap()];
    let submitted = block(generation(
        &root,
        &var("T13_KIND"),
        var("T13_ROLE") == "submit",
        var("T13_FAULT") == "1",
        cut,
    ));
    std::fs::write(root.join("done"), submitted.to_string()).unwrap();
    true
}

async fn generation(root: &Path, kind: &str, submit: bool, faulty: bool, cut: Cut) -> usize {
    let store = open_store(root, kind).await;
    let scratch = Fixture::new("memory").await;
    let mut deps = cascade_dependencies(&scratch, &root.join("ws")).await;
    let faults = Arc::new(Faults::default());
    if faulty {
        faults.refuse_dependent(PROTECTED.dependent.unwrap());
    }
    deps.storage = FaultWriter::new(store.storage.clone(), faults.clone());
    if cut == Cut::BeforeR41 {
        deps.process = Arc::new(ExitAtObservation {
            inner: deps.process.clone(),
            faults: faults.clone(),
            classified: root.join("classified"),
        });
    }
    let data = stores::reacquired(&root.join("spool-data")).await;
    let spool = ControlledSpool::new(crate::container::finish_spool::open(data).await.unwrap());
    if cut == Cut::BeforeAck {
        *spool.controls.exit_on_ack.lock().unwrap() = Some(PROTECTED.run.into());
    }
    let lease = store
        .storage
        .read(caller())
        .await
        .unwrap()
        .read_leases()
        .await
        .unwrap()
        .into_iter()
        .find(|lease| lease.run == PROTECTED.run);
    let record = match lease {
        Some(lease) => Some(finish_record(lease.lineage, lease.epoch).await),
        None => None,
    };

    if submit {
        let record = record.expect("the run holds its lease");
        let runtime = Runtime::new(deps, spool, record.lineage.clone()).unwrap();
        if cut == Cut::BeforeClassification {
            *runtime.finish.finish_observer.lock().unwrap() =
                Some(Box::new(|event: FinishEvent| {
                    if matches!(event, FinishEvent::Published(_)) {
                        std::process::abort();
                    }
                }));
        }
        let answer = runtime.finish.submit(record).await;
        panic!("the process was not cut: {answer:?}");
    }

    let lineage = store.authority.session.lineage.clone();
    let mut runtime = Runtime::assemble(deps, spool, lineage).unwrap();
    runtime.authority = Some(store.authority.clone());
    let report = runtime.recover_startup_r41().await.unwrap().finish;
    assert!(
        !matches!(cut, Cut::BeforeR41 | Cut::BeforeAck),
        "the process was not cut"
    );
    if faulty {
        let record = record.expect("a protected run keeps its lease");
        assert_eq!(
            runtime.finish.refusal(&record).await,
            Some(StoreError::InvalidFinish("synthetic dependent refusal".into()).to_string())
        );
        assert!(report.recovery_required && !report.claims_allowed());
        assert_eq!(report.kept_runs, 1);
        assert_both_gates_closed(&runtime, "protected").await;
    } else {
        assert!(report.claims_allowed());
        assert!(runtime.admit_claim().await.unwrap().is_ok());
    }
    if cut == Cut::Claim {
        assert_eligible_claims_commit(&runtime, store.storage.as_ref()).await;
    }
    let submitted = faults.submitted(PROTECTED.run);
    assert_eq!(runtime.shutdown().await.failed, 0);
    drop(runtime);
    close(store).await;
    submitted
}

/// The index of the one rename that published the finish record.
fn publication(witness: &[Vec<String>]) -> Option<usize> {
    witness
        .iter()
        .position(|line| line[0] == "rename" && line[2].contains("/spool/finish/"))
}

fn synced_after(witness: &[Vec<String>], at: usize, directory: &str) -> bool {
    witness[at + 1..]
        .iter()
        .any(|line| line[0] == "sync-dir" && line[1].ends_with(directory))
}

/// The record's bytes were synced, then published under its name, then the
/// finish directory was synced. Returns the synced inode.
fn assert_synced_publication(witness: &[Vec<String>]) -> String {
    let at = publication(witness).expect("the record was published");
    let scratch = &witness[at][1];
    let synced = witness[..at]
        .iter()
        .find(|line| line[0] == "sync-file" && &line[1] == scratch)
        .expect("the record was synced before its publication");
    assert!(synced_after(witness, at, "/spool/finish"), "{witness:?}");
    synced[2].clone()
}

#[test]
fn a_crash_before_the_record_sync_loses_the_finish_and_startup_closes_the_run_as_gone() {
    if ran_as_generation() {
        return;
    }
    for kind in ["file", "sqlite"] {
        let scene = Scene::new(
            kind,
            "a_crash_before_the_record_sync_loses_the_finish_and_startup_closes_the_run_as_gone",
        );
        seed(&scene);
        let seeded = cold(&scene);

        let cut = Generation::spawn(&scene, Role::Submit, true, Cut::BeforeSync);

        assert_cut(&cut, SIGKILL);
        let witness = scene.take_witness();
        assert!(witness.iter().any(|line| line[0] == "killed-before-sync"));
        assert_eq!(publication(&witness), None, "{witness:?}");
        // The cut fell inside publication: the error text was already in place.
        assert!(witness.iter().any(|line| {
            line[0] == "rename" && line[2].contains("/spool/error-blobs/objects/")
        }));
        assert_eq!(cold(&scene), seeded);

        let start = Generation::spawn(&scene, Role::Start, false, Cut::Claim);
        assert_eq!(submissions(&scene, &start), 0);
        let recovered = cold(&scene);
        assert!(recovered.finish_files.is_empty());
        for owned in [&recovered.protected, &recovered.other] {
            assert!(matches!(
                &owned.run.entity,
                Entity::Run(run) if run.status == RunStatus::Cancelled
            ));
            assert!(owned.lease.is_none());
            assert!(owned.result.is_none());
        }
    }
}

#[test]
fn a_synced_protected_finish_survives_each_cut_keeps_custody_and_settles_once_after_repair() {
    if ran_as_generation() {
        return;
    }
    for kind in ["file", "sqlite"] {
        let scene = Scene::new(
            kind,
            "a_synced_protected_finish_survives_each_cut_keeps_custody_and_settles_once_after_repair",
        );
        seed(&scene);
        let seeded = cold(&scene);
        assert!(seeded.finish_files.is_empty());
        let name = finish_file_name("p", PROTECTED.run);

        // Published, synced, never submitted.
        let cut = Generation::spawn(&scene, Role::Submit, true, Cut::BeforeClassification);
        assert_cut(&cut, SIGABRT);
        let inode = assert_synced_publication(&scene.take_witness());
        let published = std::fs::read(scene.spool_data().join("spool/finish").join(&name)).unwrap();
        assert_eq!(published, scene.synced_copy(&inode));
        let unclassified = cold(&scene);
        assert_eq!(unclassified.finish_files, std::slice::from_ref(&name));
        assert_eq!(unclassified.protected, seeded.protected);
        assert_eq!(unclassified.other, seeded.other);
        assert!(published_exactly(&scene, &unclassified));

        // Classified as protected; cut before R41 writes the other run.
        let cut = Generation::spawn(&scene, Role::Start, true, Cut::BeforeR41);
        assert_cut(&cut, SIGABRT);
        assert_eq!(
            std::fs::read_to_string(scene.root.join("classified")).unwrap(),
            "1"
        );
        assert_eq!(cold(&scene), unclassified);

        // R41 judges the independent run and leaves the protected one.
        let start = Generation::spawn(&scene, Role::Start, true, Cut::None);
        assert_eq!(submissions(&scene, &start), 1);
        let held = cold(&scene);
        assert_eq!(held.protected, seeded.protected);
        assert_eq!(held.finish_files, std::slice::from_ref(&name));
        assert!(matches!(
            &held.other.run.entity,
            Entity::Run(run) if run.status == RunStatus::Cancelled
        ));
        assert!(held.other.lease.is_none());

        // Another restart alone grants no release.
        let start = Generation::spawn(&scene, Role::Start, true, Cut::None);
        assert_eq!(submissions(&scene, &start), 1);
        assert_eq!(cold(&scene), held);
        assert_eq!(
            std::fs::read(scene.spool_data().join("spool/finish").join(&name)).unwrap(),
            published
        );

        // Repaired: settled, then cut before the acknowledgement.
        let cut = Generation::spawn(&scene, Role::Start, false, Cut::BeforeAck);
        assert_cut(&cut, SIGABRT);
        let settled = cold(&scene);
        let record = block(async {
            let lease = seeded.protected.lease.clone().unwrap();
            finish_record(lease.lineage, lease.epoch).await
        });
        assert_settled_once(&seeded.protected, &settled.protected, &record);
        assert_eq!(settled.totals.runs, held.totals.runs + 1);
        assert_eq!(settled.totals.tasks_failed, held.totals.tasks_failed + 1);
        assert_eq!(settled.other, held.other);
        assert_eq!(settled.finish_files, std::slice::from_ref(&name));
        scene.take_witness();

        // The replay changes nothing and retires the file durably.
        let start = Generation::spawn(&scene, Role::Start, false, Cut::Claim);
        assert_eq!(submissions(&scene, &start), 1);
        let witness = scene.take_witness();
        let unlinked = witness
            .iter()
            .position(|line| line[0] == "unlink" && line[1].ends_with(&name))
            .expect("the record was unlinked");
        assert!(
            synced_after(&witness, unlinked, "/spool/finish"),
            "{witness:?}"
        );
        let retired = cold(&scene);
        assert!(retired.finish_files.is_empty());
        assert_eq!(retired.protected, settled.protected);
        assert_eq!(retired.other, settled.other);
        assert_eq!(retired.totals, settled.totals);
    }
}
