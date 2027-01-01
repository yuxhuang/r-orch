//! R100's `--stop-runs` and `--assume-stopped` over a process table that records
//! every call. The pids are invented and nothing is observed or signalled.
use super::*;
use std::collections::BTreeMap;
use std::sync::Mutex;

const REPLACED_PID: u32 = 4_000_001;
const BACKUP_PID: u32 = 4_000_002;
const THIRD_PID: u32 = 4_000_003;
const START: &str = "linux:synthetic:10";

#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Stops {
    #[default]
    End,
    Fail,
    /// The answer says stopped and the process is still there.
    Survive,
}

#[derive(Default)]
struct Table {
    live: Mutex<BTreeMap<u32, String>>,
    observed: Mutex<Vec<u32>>,
    signalled: Mutex<Vec<(u32, String)>>,
    stops: Mutex<Stops>,
}

impl Table {
    fn with(pids: &[u32]) -> Arc<Self> {
        let table = Arc::new(Self::default());
        for pid in pids {
            table
                .live
                .lock()
                .expect("the table")
                .insert(*pid, START.into());
        }
        table
    }

    fn signalled(&self) -> Vec<u32> {
        let signalled = self.signalled.lock().expect("the table");
        signalled
            .iter()
            .map(|(pid, start)| {
                assert_eq!(start, START, "signalled under another identity");
                *pid
            })
            .collect()
    }

    fn alive(&self) -> Vec<u32> {
        self.live
            .lock()
            .expect("the table")
            .keys()
            .copied()
            .collect()
    }
}

impl Processes for Arc<Table> {
    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        self.observed.lock().expect("the table").push(pid);
        self.live
            .lock()
            .expect("the table")
            .get(&pid)
            .map(|start| ProcessStart::from_recorded(start))
            .transpose()
    }

    fn stop_all(&self, identities: &[ProcessIdentity]) -> Vec<orch_core::Result<IdentifiedStop>> {
        let stops = *self.stops.lock().expect("the table");
        identities
            .iter()
            .map(|identity| {
                self.signalled
                    .lock()
                    .expect("the table")
                    .push((identity.pid, identity.start.as_str().into()));
                match stops {
                    Stops::End => {
                        self.live.lock().expect("the table").remove(&identity.pid);
                        Ok(IdentifiedStop::Stopped)
                    }
                    Stops::Fail => Err(orch_core::Error::other("synthetic: exit unconfirmed")),
                    Stops::Survive => Ok(IdentifiedStop::Stopped),
                }
            })
            .collect()
    }
}

/// Record `pid` for `run` through the storage port, so that its detail and its
/// `local` column agree. `None` records nothing.
fn recording(run: &'static str, pid: Option<u32>) -> Work {
    Box::new(move |u| {
        let record = u.get(EntityKind::Run, run)?.expect("the run");
        let Entity::Run(mut found) = record.entity else {
            panic!("not a run");
        };
        found.pid = pid;
        found.process_start = pid.map(|_| START.into());
        u.update(Entity::Run(found), record.revision)?;
        Ok(())
    })
}

/// A second run of the project, which holds no lease.
fn another(id: &'static str, pid: u32) -> Work {
    Box::new(move |u| {
        let mut run = make_run();
        run.id = id.into();
        run.attempt = 2;
        run.pid = Some(pid);
        run.process_start = Some(START.into());
        u.create(Entity::Run(Box::new(run)))?;
        Ok(())
    })
}

/// Change the live state alone, after the backup was made.
async fn change_replaced(fixture: &Fixture, work: Work) {
    let data = Arc::new(DataDir::acquire(&fixture.data_dir, &holder()).expect("the lock"));
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("the storage");
    write(&storage, work).await;
    storage.close().await.expect("a closed storage");
}

fn restore(
    fixture: &Fixture,
    table: &Arc<Table>,
    stop_runs: bool,
    assumed: &[&str],
    consent: Consent<'_>,
) -> Result<Done> {
    let holder = holder();
    let place = fixture.place(&holder);
    let mut session = Session::open(&place)?.with_run_controls(
        stop_runs,
        assumed.iter().map(|run| (*run).to_owned()).collect(),
    );
    session.processes = Box::new(table.clone());
    session.restore_agreed(
        &place,
        &fixture.backup,
        &mut |_| Ok(()),
        consent,
        &mut |_, _| Ok(true),
    )
}

/// The live database is byte for byte as it was, and nothing was staged.
#[track_caller]
fn unchanged(fixture: &Fixture, before: &[u8], result: Result<Done>, reason: &str) {
    fixture.assert_refused(before, result, reason);
}

#[tokio::test]
async fn stop_runs_signals_only_the_identity_that_the_replaced_state_records() {
    // The backup records another live process, which the replaced state does not.
    let fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let table = Table::with(&[REPLACED_PID, BACKUP_PID, THIRD_PID]);

    let done = restore(&fixture, &table, true, &["run_backup"], Consent::Flag);

    done.expect("the restore");
    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert_eq!(table.alive(), [BACKUP_PID, THIRD_PID]);
    let observed = table.observed.lock().expect("the table");
    assert!(!observed.contains(&THIRD_PID), "{observed:?}");
}

#[tokio::test]
async fn a_process_that_only_the_backup_records_is_never_signalled() {
    let fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    for stop_runs in [false, true] {
        let table = Table::with(&[BACKUP_PID]);
        let refused = restore(&fixture, &table, stop_runs, &[], Consent::Flag);
        unchanged(
            &fixture,
            &before,
            refused,
            "process 4000002 of run \"run_backup\", recorded in the backup, is alive",
        );
        assert_eq!(table.signalled(), [0_u32; 0]);
    }

    // With a live replaced process too, nothing is signalled for a restore that
    // the backup's process refuses.
    let table = Table::with(&[REPLACED_PID, BACKUP_PID]);
    let refused = restore(&fixture, &table, true, &[], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        refused,
        "recorded in the backup, is alive",
    );
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn assume_stopped_lets_only_the_named_run_pass() {
    let mut fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    change_replaced(&fixture, recording("run_backup", None)).await;
    fixture.change_backup(&records_run("run_test1", REPLACED_PID));
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID, BACKUP_PID]);

    let refused = restore(&fixture, &table, false, &["run_backup"], Consent::Flag);
    let message = refused.expect_err("one run is not named").to_string();
    assert!(message.contains("\"run_test1\""), "{message}");
    assert!(!message.contains("\"run_backup\""), "{message}");
    assert_eq!(fs::read(fixture.live()).expect("the live database"), before);

    restore(
        &fixture,
        &table,
        false,
        &["run_backup", "run_test1"],
        Consent::Flag,
    )
    .expect("both runs are named");
    assert_eq!(table.signalled(), [0_u32; 0]);
    assert_eq!(table.alive(), [REPLACED_PID, BACKUP_PID]);
}

#[tokio::test]
async fn every_live_process_is_named_with_the_state_that_records_it() {
    let fixture = Fixture::with(Some(another("run_backup", BACKUP_PID))).await;
    let table = Table::with(&[BACKUP_PID]);
    let message = restore(&fixture, &table, false, &[], Consent::Flag)
        .expect_err("a live process")
        .to_string();
    for origin in ["database to be replaced", "backup"] {
        let named =
            format!("process 4000002 of run \"run_backup\", recorded in the {origin}, is alive");
        assert!(message.contains(&named), "{message}");
    }
}

#[tokio::test]
async fn a_name_that_no_run_record_holds_is_refused() {
    let fixture = Fixture::new().await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[]);
    let refused = restore(&fixture, &table, false, &["run_nowhere"], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        refused,
        "--assume-stopped names run \"run_nowhere\", which neither state records",
    );
}

#[tokio::test]
async fn a_process_that_both_states_record_is_stopped_once() {
    let fixture = Fixture::with(Some(another("run_both", REPLACED_PID))).await;
    let table = Table::with(&[REPLACED_PID]);
    restore(&fixture, &table, true, &[], Consent::Flag).expect("the restore");
    assert_eq!(table.signalled(), [REPLACED_PID]);
}

#[tokio::test]
async fn a_declined_restore_signals_nothing() {
    let fixture = Fixture::with(Some(another("run_both", REPLACED_PID))).await;
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    let refused = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || Ok(false)),
    );
    unchanged(&fixture, &before, refused, "not confirmed");
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn nothing_is_signalled_when_the_checked_state_changes_under_the_question() {
    let fixture = Fixture::with(Some(another("run_both", REPLACED_PID))).await;
    let table = Table::with(&[REPLACED_PID, THIRD_PID]);
    let refused = restore(
        &fixture,
        &table,
        true,
        &[],
        Consent::Typed(&mut || {
            fixture.change_live(
                "UPDATE daemon_config SET revision=revision+1 WHERE key='project-directory'",
            );
            Ok(true)
        }),
    );
    let message = refused.expect_err("the records changed").to_string();
    assert!(message.contains("nothing was stopped"), "{message}");
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn a_stop_that_is_not_confirmed_refuses_the_restore() {
    for (stops, reason) in [
        (
            Stops::Fail,
            "could not be stopped: synthetic: exit unconfirmed",
        ),
        (Stops::Survive, "is still alive after the stop"),
    ] {
        let fixture = Fixture::with(Some(another("run_both", REPLACED_PID))).await;
        let before = fs::read(fixture.live()).expect("the live database");
        let table = Table::with(&[REPLACED_PID]);
        *table.stops.lock().expect("the table") = stops;
        let refused = restore(&fixture, &table, true, &[], Consent::Flag);
        unchanged(&fixture, &before, refused, reason);
    }
}

#[tokio::test]
async fn a_reused_pid_is_neither_refused_nor_signalled() {
    let fixture = Fixture::with(Some(another("run_both", REPLACED_PID))).await;
    let table = Table::with(&[]);
    table
        .live
        .lock()
        .expect("the table")
        .insert(REPLACED_PID, "linux:synthetic:11".into());
    restore(&fixture, &table, true, &[], Consent::Flag).expect("the restore");
    assert_eq!(table.signalled(), [0_u32; 0]);
}

#[tokio::test]
async fn a_record_whose_detail_does_not_agree_is_never_signalled() {
    let fixture = Fixture::with(Some(another("run_both", BACKUP_PID))).await;
    // The column alone names another process than the record's document does.
    fixture.change_live(&records_run("run_both", REPLACED_PID));
    let before = fs::read(fixture.live()).expect("the live database");
    let table = Table::with(&[REPLACED_PID]);
    let refused = restore(&fixture, &table, true, &[], Consent::Flag);
    unchanged(
        &fixture,
        &before,
        refused,
        "the records of run \"run_both\" do not agree on its process",
    );
    assert_eq!(table.signalled(), [0_u32; 0]);
}

/// TV-3 with D-1: the group is stopped and the restore goes on to set the held
/// finish of that run aside.
#[tokio::test]
async fn a_stopped_run_continues_into_the_custody_of_its_held_finish() {
    let fixture = Fixture::new().await;
    change_replaced(&fixture, recording("run_test1", Some(REPLACED_PID))).await;
    hold(&fixture, "run_test1");
    let table = Table::with(&[REPLACED_PID]);

    let done = restore(&fixture, &table, true, &[], Consent::Flag).expect("the restore");

    assert_eq!(table.signalled(), [REPLACED_PID]);
    assert!(
        matches!(
            &done.held_finishes,
            Some(HeldFinishes::Listed { finishes, .. }) if finishes.len() == 1
        ),
        "{:?}",
        done.held_finishes
    );
    assert!(!fixture.data_dir.join("spool/finish").exists());
}

/// The `local` column of `run` records the process `pid`.
fn records_run(run: &str, pid: u32) -> String {
    format!("{} WHERE id='{run}'", records(pid, START))
}
