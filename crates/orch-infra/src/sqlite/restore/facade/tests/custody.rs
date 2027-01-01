//! D-1: held finishes through consent, every forward cut, a lost reply and the
//! two manual whole-state choices. Invented data, in one process.
use super::*;
use std::collections::BTreeMap;

const DEPENDENT: &str = "SELECT status || '/' || revision FROM tasks WHERE id='tsk_dependent'";

/// The fixture with a task that waits for the claimed one, and one held finish.
async fn held() -> Fixture {
    let fixture = Fixture::with(Some(Box::new(|u| {
        let mut task = make_task();
        task.id = "tsk_dependent".into();
        task.depends_on = vec!["tsk_test1".into()];
        u.create(Entity::Task(Box::new(task)))?;
        Ok(())
    })))
    .await;
    hold(&fixture, "run_test1");
    fixture
}

/// [`tree`] below `root`, by relative name.
fn below(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    tree(root)
        .into_iter()
        .map(|(path, bytes)| (path.strip_prefix(root).expect("below").to_owned(), bytes))
        .collect()
}

/// Each member of the state that stands below `dir`.
fn members(dir: &Path) -> BTreeMap<&'static str, BTreeMap<PathBuf, Vec<u8>>> {
    marker::MEMBERS
        .iter()
        .filter(|member| fs::symlink_metadata(dir.join(member.name)).is_ok())
        .map(|member| (member.name, below(&dir.join(member.name))))
        .collect()
}

fn pre_restore(fixture: &Fixture, name: &str) -> PathBuf {
    fixture.data_dir.join("backups").join(name)
}

fn listed(run: &str, effect: held::HeldEffect) -> HeldFinishes {
    HeldFinishes::Listed {
        finishes: vec![held::HeldFinish {
            project: "p".into(),
            run: run.into(),
            effect,
        }],
        failed_check: 0,
        unreadable: 0,
    }
}

fn cancelled() -> HeldFinishes {
    listed(
        "run_test1",
        held::HeldEffect::TaskCancelled {
            task: "tsk_test1".into(),
        },
    )
}

fn read(database: &Path, sql: &str) -> String {
    let conn = Connection::open(database).expect("a synthetic database");
    conn.query_row(sql, [], |r| r.get(0)).expect("one text")
}

/// What a forward disposition leaves on both sides.
#[track_caller]
fn assert_disposed(fixture: &Fixture, pre: &str, spool: &BTreeMap<PathBuf, Vec<u8>>) {
    let archive = pre_restore(fixture, pre);
    assert_eq!(&below(&archive.join("spool")), spool, "the archived spool");
    assert_eq!(
        below(&fixture.data_dir.join("spool")),
        BTreeMap::from([(PathBuf::new(), Vec::new())]),
        "the live spool"
    );
    assert_eq!(
        fixture.read(
            "SELECT (SELECT status FROM tasks WHERE id='tsk_test1') || '/' ||
                (SELECT group_concat(status) FROM runs) || '/' ||
                (SELECT group_concat(status) FROM agents) || '/' ||
                (SELECT count(*) FROM leases) || '/' ||
                (SELECT count(*) FROM retry_queue) || '/' ||
                (SELECT count(*) FROM results)"
        ),
        "cancelled/cancelled/idle/0/0/0"
    );
    assert_eq!(
        fixture.read(DEPENDENT),
        read(&fixture.backup.join("orch.db"), DEPENDENT),
        "no cascade"
    );
    // The replaced side is as it was: claimed, leased and unfinished.
    assert_eq!(
        read(
            &archive.join("orch.db"),
            "SELECT (SELECT status FROM tasks WHERE id='tsk_test1') || '/' ||
                (SELECT group_concat(status) FROM runs) || '/' ||
                (SELECT count(*) FROM leases)"
        ),
        "in_progress/running/1"
    );
}

#[tokio::test]
async fn consent_moves_each_held_finish_aside_with_the_replaced_state() {
    for yes in [false, true] {
        let fixture = held().await;
        hold(&fixture, "run_unknown");
        write_file(&spool_directory(&fixture.data_dir).join("stray"), b"{}");
        let spool = below(&fixture.data_dir.join("spool"));

        let (disclosed, result, asked) = disclose(&fixture, yes);

        let done = result.expect("a restore");
        assert_eq!(asked, !yes);
        assert_eq!(done.held_finishes.as_ref(), disclosed.first());
        let [
            HeldFinishes::Listed {
                finishes,
                failed_check: 1,
                unreadable: 0,
            },
        ] = disclosed.as_slice()
        else {
            panic!("{disclosed:?}");
        };
        let mut effects: Vec<_> = finishes
            .iter()
            .map(|held| (held.project.as_str(), held.run.as_str(), &held.effect))
            .collect();
        effects.sort_by(|a, b| a.1.cmp(b.1));
        let cancelled = held::HeldEffect::TaskCancelled {
            task: "tsk_test1".into(),
        };
        assert_eq!(
            effects,
            [
                ("p", "run_test1", &cancelled),
                ("p", "run_unknown", &held::HeldEffect::Absent),
            ]
        );
        assert_disposed(&fixture, &done.pre_restore, &spool);
    }
}

#[tokio::test]
async fn a_declined_restore_leaves_every_held_finish_in_custody() {
    let fixture = held().await;
    let before = (tree(&fixture.data_dir), tree(&fixture.backup));
    let mut declined = || -> io::Result<bool> { Ok(false) };
    let (result, _) = fixture.restore(Consent::Typed(&mut declined));
    result.expect_err("declined");
    assert_eq!((tree(&fixture.data_dir), tree(&fixture.backup)), before);
}

/// The same names and counts, and other bytes.
#[tokio::test]
async fn held_bytes_that_change_while_the_question_stands_refuse() {
    for name in ["stray", "record"] {
        let fixture = held().await;
        let finish = spool_directory(&fixture.data_dir);
        write_file(&finish.join("stray"), b"{}");
        let path = match name {
            "stray" => finish.join("stray"),
            _ => finish.join(crate::data_dir::spool::finish_file_name("p", "run_test1")),
        };
        let database = fs::read(fixture.live()).expect("the live database");
        let mut changed = Vec::new();
        let mut changes = || -> io::Result<bool> {
            let mut bytes = fs::read(&path)?;
            match name {
                "stray" => bytes = b"[]".to_vec(),
                // Trailing space: the record still passes its check.
                _ => bytes.push(b' '),
            }
            write_file(&path, &bytes);
            changed = bytes;
            Ok(true)
        };
        let (result, _) = fixture.restore(Consent::Typed(&mut changes));
        fixture.assert_refused(&database, result, "changed after it was confirmed");
        assert_eq!(fs::read(&path).expect("kept"), changed, "{name}");
    }
}

/// D-1: an inventory that cannot be listed is part of what is agreed to.
#[tokio::test]
async fn a_spool_that_cannot_be_listed_goes_aside_only_on_consent() {
    for agrees in [false, true] {
        let fixture = Fixture::new().await;
        let finish = spool_directory(&fixture.data_dir);
        let holder = holder();
        let place = fixture.place(&holder);
        let session = Session::open(&place).expect("both locks");
        fs::remove_dir(&finish).expect("removed");
        write_file(&finish, b"not a directory");
        let before = tree(&fixture.data_dir);
        let mut disclosed = Vec::new();

        let result = session.restore(
            &place,
            &fixture.backup,
            false,
            &mut |preview| {
                if let RestorePreview::HeldFinishes(held) = preview {
                    disclosed.push(held.clone());
                    return Ok(true);
                }
                Ok(agrees || !matches!(preview, RestorePreview::Question))
            },
            &mut |_, _| Ok(true),
        );

        assert!(
            matches!(disclosed.as_slice(), [HeldFinishes::NotListed { .. }]),
            "{disclosed:?}"
        );
        if agrees {
            let done = result.expect("a restore");
            let archived = pre_restore(&fixture, &done.pre_restore).join("spool/finish");
            assert_eq!(fs::read(archived).expect("kept"), b"not a directory");
        } else {
            result.expect_err("declined");
            assert_eq!(tree(&fixture.data_dir), before);
            drop(session);
            Session::open(&place)
                .err()
                .expect("admission refuses it too");
            assert_eq!(tree(&fixture.data_dir), before);
        }
    }
}

/// Every cut that leaves the marker standing.
async fn for_each_cut(mut check: impl FnMut(Fixture, BTreeMap<PathBuf, Vec<u8>>)) {
    let mut marked = 0;
    for cut in 0.. {
        let fixture = held().await;
        let spool = below(&fixture.data_dir.join("spool"));
        if !fixture.stop_restore(&mut step_limit(cut)) {
            break;
        }
        if fixture.data_dir.join(marker::NAME).exists() {
            marked += 1;
            check(fixture, spool);
        }
    }
    assert!(marked > 10, "only {marked} cuts leave a marker");
}

/// Refuses every step after the first `cut`.
fn step_limit(cut: usize) -> impl FnMut() -> io::Result<()> {
    let mut step = 0;
    move || {
        step += 1;
        if step > cut {
            return Err(io::Error::other("synthetic stop"));
        }
        Ok(())
    }
}

/// The same-state backup, continued from every forward cut (TV-6b, PO-1).
#[tokio::test]
async fn a_continuation_from_every_cut_disposes_and_discloses_the_same() {
    for_each_cut(|fixture, spool| {
        let holder = holder();
        let done = resume(&fixture.place(&holder))
            .expect("a continuation")
            .expect("unfinished");
        assert_eq!(done.held_finishes, Some(cancelled()));
        assert_disposed(&fixture, &done.pre_restore, &spool);
    })
    .await;
}

/// TV-12: the marker is damaged, and the owner puts the whole old state back.
#[tokio::test]
async fn an_invalid_marker_keeps_both_states_and_the_whole_old_one_can_come_back() {
    let mut marked = 0;
    for cut in 0.. {
        let fixture = held().await;
        let before = members(&fixture.data_dir);
        if !fixture.stop_restore(&mut step_limit(cut)) {
            break;
        }
        let Some(marker) = damage_marker(&fixture) else {
            continue;
        };
        marked += 1;
        assert_refused_as_invalid(&fixture);

        let staging = fixture.data_dir.join(marker.staging_directory());
        let replaced = pre_restore(&fixture, &marker.pre_restore_directory());
        for (member, (was_replaced, was_staged)) in marker::MEMBERS
            .iter()
            .zip(marker.replaced.into_iter().zip(marker.staged))
            .rev()
        {
            let live = fixture.data_dir.join(member.name);
            let aside = replaced.join(member.name);
            if aside.exists() {
                remove(&live);
                fs::rename(aside, live).expect("back");
            } else if !was_replaced && was_staged {
                remove(&live);
            }
        }
        remove(&staging);
        remove(&fixture.data_dir.join(marker::NAME));

        assert_eq!(members(&fixture.data_dir), before, "cut {cut}");
        let holder = holder();
        Session::open(&fixture.place(&holder)).expect("it is admitted again");
        // Custody is back and nothing was settled.
        assert_eq!(
            fixture.read(
                "SELECT (SELECT count(*) FROM leases) || '/' ||
                    (SELECT group_concat(status) FROM runs) || '/' ||
                    (SELECT count(*) FROM results)"
            ),
            "1/running/0",
            "cut {cut}"
        );
        let root = ConfinedDir::open(&fixture.data_dir).expect("the data directory");
        assert_eq!(
            held::inventory(&root),
            listed("run_test1", held::HeldEffect::NotJudged),
            "cut {cut}"
        );
    }
    assert!(marked > 10, "only {marked} cuts leave a marker");
}

/// TV-13: the marker is damaged, and the owner takes the whole new state.
#[tokio::test]
async fn an_invalid_marker_can_be_taken_forward_whole_with_the_old_spool_aside() {
    for_each_cut(|fixture, spool| {
        let Some(marker) = damage_marker(&fixture) else {
            return;
        };
        assert_refused_as_invalid(&fixture);

        let staging = fixture.data_dir.join(marker.staging_directory());
        let replaced = pre_restore(&fixture, &marker.pre_restore_directory());
        for (member, was_replaced) in marker::MEMBERS.iter().zip(marker.replaced) {
            let live = fixture.data_dir.join(member.name);
            let aside = replaced.join(member.name);
            if was_replaced && !aside.exists() && live.exists() {
                fs::rename(live, aside).expect("aside");
            }
        }
        for member in &marker::MEMBERS {
            let staged = staging.join(member.name);
            if staged.exists() {
                fs::rename(staged, fixture.data_dir.join(member.name)).expect("in");
            }
        }
        remove(&staging);
        remove(&fixture.data_dir.join(marker::NAME));

        let holder = holder();
        Session::open(&fixture.place(&holder)).expect("it is admitted");
        assert_disposed(&fixture, &marker.pre_restore_directory(), &spool);
    })
    .await;
}

fn remove(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => fs::remove_dir_all(path).expect("removed"),
        Ok(_) => fs::remove_file(path).expect("removed"),
        Err(_) => {}
    }
}

/// The marker that stood, now one byte that no command reads.
fn damage_marker(fixture: &Fixture) -> Option<Marker> {
    let path = fixture.data_dir.join(marker::NAME);
    let marker = Marker::decode(&fs::read(&path).ok()?).expect("a marker");
    write_file(&path, b"{");
    Some(marker)
}

#[track_caller]
fn assert_refused_as_invalid(fixture: &Fixture) {
    let holder = holder();
    let place = fixture.place(&holder);
    let before = tree(&fixture.data_dir);
    resume(&place).expect_err("continue");
    abandon(&place).expect_err("abandon");
    Session::open(&place).err().expect("a fresh restore");
    assert_eq!(tree(&fixture.data_dir), before);
}

/// The effects were read from the backup by name. The bytes that are installed
/// have to say the same of every held finish. Here the file holds no lease
/// whenever a pass of the checks reads it by name; runs, identities, policy and
/// workspaces are the same in both, so only the effect can tell.
#[tokio::test]
async fn a_held_finish_judged_from_other_bytes_than_the_staged_ones_installs_nothing() {
    let fixture = held().await;
    let database = fixture.backup.join("orch.db");
    let stated = fs::read(&database).expect("the backup's database");
    change(&database, "DELETE FROM leases");
    let other = fs::read(&database).expect("the other bytes");
    write_file(&database, &stated);
    let live = fs::read(fixture.live()).expect("the live database");
    let spool = below(&fixture.data_dir.join("spool"));

    let holder = holder();
    let place = fixture.place(&holder);
    let path = database.clone();
    VERIFIED.set(Some(Box::new(move || write_file(&path, &other))));
    // The last call of each pass of the checks.
    let mut room = |_: &Path, _: u64| -> io::Result<bool> {
        write_file(&database, &stated);
        Ok(true)
    };
    let mut typed = || -> io::Result<bool> { Ok(true) };
    let mut disclosed = Vec::new();
    let result = Session::open(&place).and_then(|session| {
        session.restore_agreed(
            &place,
            &fixture.backup,
            &mut |preview| {
                if let RestorePreview::HeldFinishes(held) = preview {
                    disclosed.push(held.clone());
                }
                Ok(())
            },
            Consent::Typed(&mut typed),
            &mut room,
        )
    });

    assert_eq!(
        disclosed,
        [listed("run_test1", held::HeldEffect::Unleased)],
        "{result:?}"
    );
    // The staged copy stays for the next run to sweep; nothing live has moved.
    let message = result.expect_err("another effect").to_string();
    assert!(
        message.contains("does not hold what was disclosed"),
        "{message}"
    );
    assert_eq!(fs::read(fixture.live()).expect("the live database"), live);
    assert!(!fixture.data_dir.join(marker::NAME).exists());
    assert_eq!(below(&fixture.data_dir.join("spool")), spool);
    for entry in fs::read_dir(fixture.data_dir.join("backups")).expect("the backups") {
        let name = entry.expect("an entry").file_name();
        assert!(
            !name.to_string_lossy().starts_with("pre-restore-"),
            "{name:?}"
        );
    }
}

/// With no valid finish there is nothing to judge, so the backup is not read.
#[tokio::test]
async fn a_recomputation_reads_the_backup_only_for_a_valid_finish() {
    for valid in [false, true] {
        let fixture = Fixture::new().await;
        write_file(&spool_directory(&fixture.data_dir).join("stray"), b"{}");
        if valid {
            hold(&fixture, "run_test1");
        }
        let (disclosed, result, _) = disclose(&fixture, true);
        let done = result.expect("a restore");
        let root = ConfinedDir::open(&fixture.data_dir).expect("the data directory");
        let name = fixture
            .backup
            .file_name()
            .and_then(|n| n.to_str())
            .expect("a name");
        let manifest = manifest_digest(&ConfinedDir::open(&fixture.backup).expect("the backup"))
            .expect("its digest");
        let before = REJUDGED.get();

        let again = recomputed(&root, &fixture.data_dir, &done.pre_restore, name, &manifest);

        assert_eq!(disclosed, [again]);
        assert_eq!(REJUDGED.get() - before, u64::from(valid), "valid: {valid}");
    }
}

/// The bytes that are judged have to be the bytes that were verified. A backup
/// that is written or replaced in between judges nothing, even where it holds
/// the same bytes again.
#[tokio::test]
async fn a_recomputation_from_a_backup_that_changes_while_it_is_read_judges_nothing() {
    for change_kind in ["rewritten", "touched", "file replaced", "folder replaced"] {
        let fixture = held().await;
        let (disclosed, result, _) = disclose(&fixture, true);
        let done = result.expect("a restore");
        let root = ConfinedDir::open(&fixture.data_dir).expect("the data directory");
        let name = fixture
            .backup
            .file_name()
            .and_then(|n| n.to_str())
            .expect("a name");
        let manifest = manifest_digest(&ConfinedDir::open(&fixture.backup).expect("the backup"))
            .expect("its digest");
        let again = || recomputed(&root, &fixture.data_dir, &done.pre_restore, name, &manifest);
        assert_eq!(disclosed, [again()], "{change_kind}");

        let database = fixture.backup.join("orch.db");
        let stated = fs::read(&database).expect("the backup's database");
        change(&database, "DELETE FROM leases");
        let other = fs::read(&database).expect("the other bytes");
        write_file(&database, &stated);
        let backup = fixture.backup.clone();
        let aside = fixture.temp.path().join("aside");
        VERIFIED.set(Some(Box::new(move || match change_kind {
            "rewritten" => write_file(&database, &other),
            "touched" => fs::File::options()
                .write(true)
                .open(&database)
                .and_then(|file| file.set_modified(std::time::UNIX_EPOCH))
                .expect("another time"),
            "file replaced" => {
                fs::rename(&database, &aside).expect("aside");
                write_file(&database, &other);
            }
            _ => {
                fs::rename(&backup, &aside).expect("aside");
                fs::create_dir(&backup).expect("another folder");
                write_file(&database, &other);
            }
        })));
        let found = again();
        VERIFIED.set(None);

        assert_eq!(
            found,
            listed("run_test1", held::HeldEffect::NotJudged),
            "{change_kind}"
        );
    }
}

/// Gives a directory mode 0700 back, on a failed assertion too.
struct PrivateAgain(PathBuf);

impl Drop for PrivateAgain {
    fn drop(&mut self) {
        // A panic here would abort a test that already fails.
        let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
    }
}

/// After the marker is gone there is no record of what was shown; the same
/// inputs give the same listing, and other inputs say what they cannot tell.
#[tokio::test]
async fn a_recomputation_after_a_lost_reply_reports_what_it_can_still_check() {
    let fixture = held().await;
    let (disclosed, result, _) = disclose(&fixture, true);
    let done = result.expect("a restore");
    let root = ConfinedDir::open(&fixture.data_dir).expect("the data directory");
    let name = fixture
        .backup
        .file_name()
        .and_then(|n| n.to_str())
        .expect("a name");
    let manifest = manifest_digest(&ConfinedDir::open(&fixture.backup).expect("the backup"))
        .expect("its digest");
    let again = || recomputed(&root, &fixture.data_dir, &done.pre_restore, name, &manifest);
    assert_eq!(disclosed, [again()]);

    let unjudged = listed("run_test1", held::HeldEffect::NotJudged);
    let database = fixture.backup.join("orch.db");
    let original = fs::read(&database).expect("the backup's database");
    change(&database, "DELETE FROM leases");
    assert_eq!(again(), unjudged, "a changed database");
    write_file(&database, &original);
    assert_eq!(disclosed, [again()]);
    fs::rename(&fixture.backup, fixture.temp.path().join("gone")).expect("gone");
    assert_eq!(again(), unjudged, "no backup");

    let finish = pre_restore(&fixture, &done.pre_restore).join("spool/finish");
    fs::set_permissions(&finish, fs::Permissions::from_mode(0o000)).expect("its mode");
    // Dropped before `fixture`, whose folder could not be removed otherwise.
    let _private = PrivateAgain(finish);
    assert!(
        matches!(again(), HeldFinishes::NotListed { .. }),
        "{:?}",
        again()
    );
}

/// A continuation whose backup is gone still completes.
#[tokio::test]
async fn a_continuation_without_its_backup_completes_and_says_what_it_cannot_judge() {
    let fixture = held().await;
    assert!(fixture.stop_restore(&mut step_limit(6)));
    fs::rename(&fixture.backup, fixture.temp.path().join("gone")).expect("gone");
    let holder = holder();
    let done = resume(&fixture.place(&holder))
        .expect("a continuation")
        .expect("unfinished");
    assert_eq!(
        done.held_finishes,
        Some(listed("run_test1", held::HeldEffect::NotJudged))
    );
}
