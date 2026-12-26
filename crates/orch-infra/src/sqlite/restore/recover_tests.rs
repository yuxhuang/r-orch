use super::*;
use crate::sqlite::restore::{
    layout::{Classification, Observed, RecoveryRead, classify},
    marker::archive::ArchiveMarker,
    recover::{
        Admitted, Command, Route, Step as RecoveryStep, admit, archive::read_layout, clear_at,
    },
    sweep::sweep,
};

fn temporary(swap: &Swap, digits: &str) -> PathBuf {
    swap.root().join(format!("{MARKER}.tmp-{digits}"))
}

fn plant_temporaries(swap: &Swap) -> [PathBuf; 3] {
    let paths = ["1", "2", "3"].map(|n| temporary(swap, &n.repeat(32)));
    let mut other = swap.marker();
    other.direction = match other.direction {
        Direction::Forward => Direction::Back,
        Direction::Back => Direction::Forward,
    };
    let whole = other.encode().unwrap();
    for (path, bytes) in paths.iter().zip([&b""[..], b"{", &whole]) {
        private(path, bytes);
    }
    paths
}

fn back_marker(swap: &Swap) {
    let mut marker = swap.marker();
    marker.direction = Direction::Back;
    private(&swap.root().join(MARKER), &marker.encode().unwrap());
}

#[track_caller]
fn accepted(swap: &Swap, command: Command) -> Admitted<'_> {
    admit(swap.fixture.data.root(), command).unwrap().unwrap()
}

#[track_caller]
fn refused(swap: &Swap, command: Command) -> String {
    let before = snapshot(&swap.root());
    let error = admit(swap.fixture.data.root(), command).unwrap_err();
    assert_eq!(snapshot(&swap.root()), before, "{command:?}: {error}");
    error.to_string()
}

fn check_cut(swap: &Swap, stop: usize, final_at: usize) -> Vec<String> {
    let (result, trace) = swap.traced(Some(stop));
    if stop == trace.len() {
        result.unwrap();
    } else {
        assert_eq!(trace.len(), stop + 1);
        assert!(result.unwrap_err().to_string().contains("synthetic stop"));
    }
    plant_temporaries(swap);
    let before = snapshot(&swap.root());
    let admitted = accepted(swap, Command::Continue);
    let marker = swap.marker();
    let list = |path: &Path| ConfinedDir::open(path).unwrap().list().unwrap();
    let Classification::Ordinary(states) = classify(
        &marker,
        RecoveryRead::Forward,
        Observed {
            live: &list(&swap.root()),
            staging: Some(&list(&swap.staging())),
            pre_restore: Some(&list(&swap.replaced())),
        },
    )
    .unwrap() else {
        panic!("staging is present at cut {stop}");
    };
    let expected = if stop < final_at {
        Route::MoveForward(states)
    } else {
        Route::FinalCheck
    };
    assert_eq!(admitted.marker, marker);
    assert_eq!(admitted.route, expected, "cut {stop}");
    assert_eq!(
        accepted(swap, Command::Abandon).route,
        Route::TurnBack(states),
        "cut {stop}"
    );
    assert_eq!(snapshot(&swap.root()), before, "cut {stop}");
    trace
}

#[tokio::test]
async fn av01_av04_full_cuts_and_reverse_renames() {
    let swap = Swap::new(false, with_sidecars).await;
    for stop in 3..=40 {
        let trace = check_cut(&swap, stop, 38);
        check_reverse(&swap, &trace[..stop]);
    }
}

#[tokio::test]
async fn av02_av04_database_only_cuts_keep_live_directories() {
    let swap = Swap::new(true, with_sidecars).await;
    for removed in [&[][..], &["blobs"], &["repos"], &KEPT] {
        // Restore the fixture's kept names for the next combination.
        for name in KEPT {
            fs::create_dir_all(swap.root().join(name)).unwrap();
        }
        absent(&swap.root(), removed);
        let kept = KEPT.map(|name| directory(&swap.root(), name));
        for stop in 3..=28 {
            let trace = check_cut(&swap, stop, 26);
            check_reverse(&swap, &trace[..stop]);
            assert_eq!(
                KEPT.map(|name| directory(&swap.root(), name)),
                kept,
                "{removed:?}, cut {stop}"
            );
        }
    }
}

fn check_reverse(swap: &Swap, done: &[String]) {
    back_marker(swap);
    let check = || {
        let marker = swap.marker();
        let before = snapshot(&swap.root());
        let admitted = accepted(swap, Command::Abandon);
        if abandonment_ended(&marker, &swap.lies()) {
            assert_eq!(admitted.route, Route::CleanUpBack);
        } else {
            assert!(matches!(admitted.route, Route::MoveBack(_)));
        }
        assert_eq!(snapshot(&swap.root()), before);
        assert!(refused(swap, Command::Continue).contains("--abandon"));
    };
    check();
    swap.undo(done, check);
}

#[tokio::test]
async fn av05_ended_back_accepts_partial_unknown_and_missing_scratch() {
    for database_only in [false, true] {
        let swap = Swap::new(database_only, with_sidecars).await;
        swap.traced(Some(3)).0.unwrap_err();
        back_marker(&swap);
        plant_temporaries(&swap);
        let check = || assert_eq!(accepted(&swap, Command::Abandon).route, Route::CleanUpBack);
        check();
        fs::remove_file(swap.staging().join("orch.db")).unwrap();
        check();
        symlink("missing", swap.staging().join("unknown")).unwrap();
        check();
        fs::remove_dir(swap.replaced()).unwrap();
        check();
        fs::remove_dir_all(swap.staging()).unwrap();
        check();
        fs::rename(
            swap.root().join("backups"),
            swap.root().join("backups-aside"),
        )
        .unwrap();
        check();
    }
}

#[tokio::test]
async fn av06_av07_ended_back_refuses_kept_names_and_missing_live_members() {
    let swap = Swap::new(true, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    back_marker(&swap);
    plant_temporaries(&swap);
    fs::remove_file(swap.staging().join("orch.db")).unwrap();
    for name in KEPT {
        let path = swap.staging().join(name);
        fs::create_dir(&path).unwrap();
        refused(&swap, Command::Abandon);
        fs::remove_dir(&path).unwrap();
        private(&path, b"synthetic");
        refused(&swap, Command::Abandon);
        fs::remove_file(&path).unwrap();
        for target in ["../orch.db", "missing"] {
            symlink(target, &path).unwrap();
            refused(&swap, Command::Abandon);
            fs::remove_file(&path).unwrap();
        }
    }
    fs::remove_dir_all(swap.staging()).unwrap();
    assert_eq!(accepted(&swap, Command::Abandon).route, Route::CleanUpBack);
    fs::remove_file(swap.root().join("orch.db")).unwrap();
    refused(&swap, Command::Abandon);
}

#[tokio::test]
async fn av08_av09_av18_final_check_keeps_evidence_and_validates_placements() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(None).0.unwrap();
    plant_temporaries(&swap);
    for remove_staging in [false, true] {
        if remove_staging {
            fs::remove_dir(swap.staging()).unwrap();
            assert!(refused(&swap, Command::Abandon).contains("--continue"));
        }
        let before = snapshot(&swap.root());
        let admitted = accepted(&swap, Command::Continue);
        assert_eq!(admitted.route, Route::FinalCheck);
        assert!(
            clear_at(&swap.fixture.data, admitted, &mut |_| panic!(
                "cleanup step"
            ))
            .is_err()
        );
        assert_eq!(snapshot(&swap.root()), before);
    }
    let wal = swap.root().join("orch.db-wal");
    private(&wal, b"synthetic");
    refused(&swap, Command::Continue);
    fs::remove_file(&wal).unwrap();
    for dir in [swap.root(), swap.replaced()] {
        let generation = dir.join("generation");
        let aside = swap.root().join("aside");
        fs::rename(&generation, &aside).unwrap();
        refused(&swap, Command::Continue);
        fs::rename(&aside, &generation).unwrap();
    }
}

#[tokio::test]
async fn av10_unexpected_layouts_refuse_before_cleanup() {
    for case in [
        "three places",
        "no place",
        "wal and shm live",
        "unknown staging",
        "unknown replaced",
        "wrong type",
    ] {
        let swap = Swap::new(false, with_sidecars).await;
        swap.traced(Some(26)).0.unwrap_err();
        plant_temporaries(&swap);
        match case {
            "three places" => private(&swap.root().join("generation"), b"synthetic"),
            "no place" => {
                absent(&swap.staging(), &["generation"]);
                absent(&swap.replaced(), &["generation"]);
            }
            "wal and shm live" => {
                for name in ["orch.db-wal", "orch.db-shm"] {
                    fs::rename(swap.replaced().join(name), swap.root().join(name)).unwrap();
                }
            }
            "unknown staging" => private(&swap.staging().join("unknown"), b""),
            "unknown replaced" => private(&swap.replaced().join("unknown"), b""),
            _ => {
                fs::remove_dir_all(swap.staging().join("spool")).unwrap();
                private(&swap.staging().join("spool"), b"");
            }
        }
        refused(&swap, Command::Continue);
        refused(&swap, Command::Abandon);
        back_marker(&swap);
        refused(&swap, Command::Abandon);
    }
}

#[tokio::test]
async fn av11_bad_markers_never_promote_a_valid_temporary() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    let marker = swap.root().join(MARKER);
    let valid = fs::read(&marker).unwrap();
    let temporary = temporary(&swap, &"a".repeat(32));
    private(&temporary, &valid);
    let mut oversized = valid.clone();
    oversized.resize(MAX_BYTES + 1, b' ');
    let mut wrong_format = swap.marker();
    wrong_format.format += 1;
    let mut unknown: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    unknown["synthetic"] = true.into();
    for bytes in [
        Vec::new(),
        valid[..valid.len() - 2].to_vec(),
        oversized,
        serde_json::to_vec(&wrong_format).unwrap(),
        serde_json::to_vec(&unknown).unwrap(),
    ] {
        private(&marker, &bytes);
        refused(&swap, Command::Continue);
        refused(&swap, Command::Abandon);
    }
    absent(&swap.root(), &[MARKER]);
    symlink(&temporary, &marker).unwrap();
    refused(&swap, Command::Continue);
    absent(&swap.root(), &[MARKER]);
    fs::create_dir(&marker).unwrap();
    refused(&swap, Command::Continue);
    absent(&swap.root(), &[MARKER]);
    fs::hard_link(&temporary, &marker).unwrap();
    refused(&swap, Command::Continue);
}

#[tokio::test]
async fn av12_av13_each_clearing_route_restarts_after_each_interruption() {
    for (stop, back, command) in [
        (3, false, Command::Continue),
        (3, false, Command::Abandon),
        (7, true, Command::Abandon),
        (3, true, Command::Abandon),
    ] {
        let swap = Swap::new(false, with_sidecars).await;
        swap.traced(Some(stop)).0.unwrap_err();
        if back {
            back_marker(&swap);
        }
        for fail_at in [None, Some(0), Some(1), Some(2), Some(3), Some(4)] {
            let paths = plant_temporaries(&swap);
            let mut expected = snapshot(&swap.root());
            expected.remove(Path::new("")); // Root times change at each unlink.
            let names = paths.each_ref().map(|path| path.file_name().unwrap());
            for name in names {
                expected.remove(Path::new(name));
            }
            let admitted = accepted(&swap, command);
            assert!(matches!(
                (stop, back, command, &admitted.route),
                (_, false, Command::Continue, Route::MoveForward(_))
                    | (_, false, Command::Abandon, Route::TurnBack(_))
                    | (7, true, Command::Abandon, Route::MoveBack(_))
                    | (3, true, Command::Abandon, Route::CleanUpBack)
            ));
            let mut steps = 0;
            let root_inode = fs::metadata(swap.root()).unwrap().ino();
            let outcome = clear_at(&swap.fixture.data, admitted, &mut |step| {
                // A sync of the root, each removal in name order and a sync again.
                if (1..=names.len()).contains(&steps) {
                    assert!(matches!(step, RecoveryStep::Remove(name) if name == names[steps - 1]));
                } else {
                    assert!(
                        matches!(step, RecoveryStep::Sync(fd) if nix::sys::stat::fstat(fd)?.st_ino == root_inode)
                    );
                }
                steps += 1;
                if fail_at == Some(steps - 1) {
                    return Err(io::Error::other("synthetic stop"));
                }
                Ok(())
            });
            if let Some(failed) = fail_at {
                assert!(outcome.unwrap_err().to_string().contains("synthetic stop"));
                assert_eq!(steps, failed + 1);
                let removed = failed.saturating_sub(1);
                for (index, path) in paths.iter().enumerate() {
                    assert_eq!(path.exists(), index >= removed);
                }
                let mut syncs = 0;
                assert_eq!(
                    clear_at(&swap.fixture.data, accepted(&swap, command), &mut |step| {
                        syncs += usize::from(matches!(step, RecoveryStep::Sync(_)));
                        Ok(())
                    })
                    .unwrap(),
                    3 - removed
                );
                assert_eq!(syncs, 2);
            } else {
                assert_eq!(outcome.unwrap(), 3);
                assert_eq!(steps, 5);
            }
            let mut actual = snapshot(&swap.root());
            actual.remove(Path::new(""));
            assert_eq!(actual, expected);
        }
    }
}

#[tokio::test]
async fn av14_av15_sync_on_empty_cleanup_and_preserve_near_misses() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    for digits in [
        "a".repeat(31),
        "a".repeat(33),
        "A".repeat(32),
        "a".repeat(32) + ".extra",
    ] {
        private(&temporary(&swap, &digits), b"near miss");
    }
    fs::create_dir(temporary(&swap, &"d".repeat(32))).unwrap();
    symlink("missing", temporary(&swap, &"e".repeat(32))).unwrap();
    let other = swap.root().join("other");
    private(&other, b"other");
    fs::hard_link(&other, temporary(&swap, &"f".repeat(32))).unwrap();
    let before = snapshot(&swap.root());
    for _ in 0..2 {
        let mut syncs = 0;
        assert_eq!(
            clear_at(
                &swap.fixture.data,
                accepted(&swap, Command::Continue),
                &mut |step| {
                    assert!(matches!(step, RecoveryStep::Sync(_)));
                    syncs += 1;
                    Ok(())
                }
            )
            .unwrap(),
            0
        );
        assert_eq!(syncs, 2);
        assert_eq!(snapshot(&swap.root()), before);
    }
}

#[tokio::test]
async fn a_failed_sync_before_cleanup_keeps_every_marker_and_the_retry_syncs_first() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    let paths = plant_temporaries(&swap);
    let root_inode = fs::metadata(swap.root()).unwrap().ino();
    let label = |step: &RecoveryStep<'_>| {
        // What stands on the disk as the step is about to happen.
        let left = paths.iter().filter(|path| path.exists()).count();
        match step {
            RecoveryStep::Remove(name) => format!("remove {name:?}, {left} left"),
            RecoveryStep::Sync(fd) => {
                assert_eq!(nix::sys::stat::fstat(fd).unwrap().st_ino, root_inode);
                format!("sync root, {left} left")
            }
        }
    };
    let before = snapshot(&swap.root());

    let mut trace = Vec::new();
    let error = clear_at(
        &swap.fixture.data,
        accepted(&swap, Command::Continue),
        &mut |step| {
            trace.push(label(&step));
            Err(io::Error::other("synthetic sync failure"))
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("synthetic sync failure"));
    assert_eq!(trace, ["sync root, 3 left"]);
    assert_eq!(snapshot(&swap.root()), before);

    trace.clear();
    let removed = clear_at(
        &swap.fixture.data,
        accepted(&swap, Command::Continue),
        &mut |step| {
            trace.push(label(&step));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(removed, 3);
    let [first, second, third] = paths
        .each_ref()
        .map(|path| path.file_name().unwrap().to_owned());
    assert_eq!(
        trace,
        [
            "sync root, 3 left".to_owned(),
            format!("remove {first:?}, 3 left"),
            format!("remove {second:?}, 2 left"),
            format!("remove {third:?}, 1 left"),
            "sync root, 0 left".to_owned(),
        ]
    );
    // The standing marker is not this cleanup's to remove.
    assert_eq!(swap.marker().direction, Direction::Forward);
}

#[tokio::test]
async fn av16_unopenable_late_temporary_preserves_earlier_one() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    let paths = plant_temporaries(&swap);
    let late = &paths[2];
    fs::set_permissions(late, PermissionsExt::from_mode(0o000)).unwrap();
    let before = fs::metadata(late).unwrap();
    let earlier = fs::metadata(&paths[1]).unwrap();
    let result = admit(swap.fixture.data.root(), Command::Continue);
    let after = fs::metadata(late).unwrap();
    assert_eq!(
        (before.ino(), before.mode(), before.ctime_nsec()),
        (after.ino(), after.mode(), after.ctime_nsec())
    );
    fs::set_permissions(late, PermissionsExt::from_mode(0o600)).unwrap();
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("Permission denied")
    );
    assert_eq!(fs::metadata(&paths[1]).unwrap().ino(), earlier.ino());
    assert_eq!(fs::read(&paths[1]).unwrap(), b"{");
    assert!(paths[0].exists());
    assert_eq!(
        accepted(&swap, Command::Continue).route,
        Route::MoveForward([crate::sqlite::restore::layout::MemberState::ReplacedLive; 7])
    );
}

#[tokio::test]
async fn av17_missing_marker_leaves_scratch_for_the_sweep() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(2)).0.unwrap_err();
    let before = snapshot(&swap.root());
    for command in [Command::Continue, Command::Abandon] {
        assert!(admit(swap.fixture.data.root(), command).unwrap().is_none());
        assert_eq!(snapshot(&swap.root()), before);
    }
    let swept = sweep(&swap.fixture.data).unwrap();
    assert_eq!(
        (swept.staging, swept.temporaries, swept.pre_restore),
        (1, 1, 1)
    );
}

#[tokio::test]
async fn cleanup_refuses_another_root_and_a_changed_layout() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    plant_temporaries(&swap);
    let other = Swap::new(false, with_sidecars).await;
    let before = snapshot(&other.root());
    let admitted = accepted(&swap, Command::Continue);
    assert!(
        clear_at(&other.fixture.data, admitted, &mut |_| panic!(
            "cleanup step"
        ))
        .is_err()
    );
    assert_eq!(snapshot(&other.root()), before);

    let reopened = ConfinedDir::open(&swap.root()).unwrap();
    let admitted = admit(&reopened, Command::Continue).unwrap().unwrap();
    let before = snapshot(&swap.root());
    assert!(
        clear_at(&swap.fixture.data, admitted, &mut |_| panic!(
            "cleanup step"
        ))
        .is_err()
    );
    assert_eq!(snapshot(&swap.root()), before);

    let admitted = accepted(&swap, Command::Continue);
    fs::rename(swap.root().join("orch.db"), swap.replaced().join("orch.db")).unwrap();
    assert!(matches!(
        accepted(&swap, Command::Continue).route,
        Route::MoveForward(_)
    ));
    let before = snapshot(&swap.root());
    assert!(
        clear_at(&swap.fixture.data, admitted, &mut |_| panic!(
            "cleanup step"
        ))
        .is_err()
    );
    assert_eq!(snapshot(&swap.root()), before);
}

/// The first version of an archive marker over the restore that `plain` names.
fn archived(plain: &Marker) -> ArchiveMarker {
    ArchiveMarker::new(plain.clone(), "prj_test1", &"9a".repeat(32)).unwrap()
}

fn stand(swap: &Swap, bytes: &[u8]) {
    private(&swap.root().join(MARKER), bytes);
}

/// What the archive read gives with `marker` standing, having changed nothing.
#[track_caller]
fn read_archive(
    swap: &Swap,
    marker: &ArchiveMarker,
    command: Command,
) -> std::result::Result<Route, String> {
    stand(swap, &marker.encode().unwrap());
    let before = snapshot(&swap.root());
    let read = read_layout(swap.fixture.data.root(), command);
    assert_eq!(snapshot(&swap.root()), before, "{command:?}");
    read.map(|read| {
        let read = read.unwrap();
        assert_eq!(&read.marker, marker);
        read.route
    })
    .map_err(|error| error.to_string())
}

#[track_caller]
fn refused_read(swap: &Swap, marker: &ArchiveMarker, command: Command) -> String {
    read_archive(swap, marker, command).unwrap_err()
}

/// Holds the archive read of the layout that stands to what plain recovery
/// admits for it, `forward` and `back`, under both commands.
#[track_caller]
fn assert_parity(swap: &Swap, plain: &Marker) {
    let forward = archived(plain);
    for (direction, version) in [
        (Direction::Forward, forward.clone()),
        (Direction::Back, forward.back().unwrap()),
    ] {
        let mut marker = plain.clone();
        marker.direction = direction;
        for command in [Command::Continue, Command::Abandon] {
            stand(swap, &marker.encode().unwrap());
            let admitted = admit(swap.fixture.data.root(), command)
                .map(|admitted| admitted.unwrap().route)
                .map_err(|error| error.to_string());
            assert_eq!(
                read_archive(swap, &version, command),
                admitted,
                "{direction:?} {command:?}"
            );
        }
    }
}

/// At every stop of a swap up to `end`, its last step, and in every layout that
/// undoing the moves passes through. From `moved_at` on, no member is left to move.
async fn check_archive_cuts(database_only: bool, moved_at: usize, end: usize) {
    let swap = Swap::new(database_only, with_sidecars).await;
    for stop in 3..=end {
        let (result, trace) = swap.traced(Some(stop));
        if stop == end {
            result.unwrap();
            assert_eq!(trace.len(), end);
        } else {
            assert_eq!(trace.len(), stop + 1, "cut {stop}");
            let error = result.unwrap_err().to_string();
            assert!(error.contains("synthetic stop"), "cut {stop}: {error}");
        }
        let plain = swap.marker();
        assert_parity(&swap, &plain);

        let forward = archived(&plain);
        let discovery = forward.discovery().unwrap();
        let moved = stop >= moved_at;
        let onward = read_archive(&swap, &forward, Command::Continue).unwrap();
        assert_eq!(onward == Route::FinalCheck, moved, "cut {stop}");
        // The same layout permits abandonment before the transition only.
        assert!(matches!(
            read_archive(&swap, &forward, Command::Abandon),
            Ok(Route::TurnBack(_))
        ));
        assert!(
            refused_read(&swap, &discovery, Command::Abandon)
                .ends_with("discovery publication has begun; use --continue")
        );
        let onward = read_archive(&swap, &discovery, Command::Continue);
        if moved {
            assert_eq!(onward, Ok(Route::FinalCheck), "cut {stop}");
        } else {
            let error = onward.unwrap_err();
            assert!(
                error.ends_with("but members are still to be moved"),
                "cut {stop}: {error}"
            );
        }

        swap.undo(&trace[..stop], || assert_parity(&swap, &plain));
    }
}

#[tokio::test]
async fn archive_reads_match_plain_admission_and_turn_at_discovery_at_full_cuts() {
    check_archive_cuts(false, 38, 40).await;
}

#[tokio::test]
async fn archive_reads_match_plain_admission_and_turn_at_discovery_at_database_only_cuts() {
    check_archive_cuts(true, 26, 28).await;
}

#[tokio::test]
async fn archive_reads_with_staging_gone_check_placements_and_refuse_abandonment() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(None).0.unwrap();
    let plain = swap.marker();
    fs::remove_dir(swap.staging()).unwrap();
    assert_parity(&swap, &plain);

    let forward = archived(&plain);
    let discovery = forward.discovery().unwrap();
    for version in [&forward, &discovery] {
        assert_eq!(
            read_archive(&swap, version, Command::Continue),
            Ok(Route::FinalCheck)
        );
    }
    assert!(
        refused_read(&swap, &forward, Command::Abandon)
            .ends_with("staging is gone; use --continue")
    );
    assert!(
        refused_read(&swap, &discovery, Command::Abandon)
            .ends_with("discovery publication has begun; use --continue")
    );
    assert!(
        refused_read(&swap, &forward.back().unwrap(), Command::Abandon)
            .ends_with("staging is absent before abandonment has ended")
    );

    // The missing directory does not excuse the placements.
    private(&swap.root().join("orch.db-wal"), b"synthetic");
    for version in [&forward, &discovery] {
        let error = refused_read(&swap, version, Command::Continue);
        assert!(
            error.contains("unexpected placement for orch.db-wal"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn archive_reads_under_back_accept_an_ended_abandonment_only_as_plain_does() {
    let swap = Swap::new(true, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    let plain = swap.marker();
    let back = archived(&plain).back().unwrap();
    let ended = |swap: &Swap| {
        assert_eq!(
            read_archive(swap, &back, Command::Abandon),
            Ok(Route::CleanUpBack)
        );
        assert!(
            refused_read(swap, &back, Command::Continue)
                .ends_with("abandonment has begun; use --abandon")
        );
        assert_parity(swap, &plain);
    };
    ended(&swap);
    for name in KEPT {
        let kept = swap.staging().join(name);
        fs::create_dir(&kept).unwrap();
        refused_read(&swap, &back, Command::Abandon);
        assert_parity(&swap, &plain);
        fs::remove_dir(&kept).unwrap();
    }
    // What is left of the scratch directory is not read.
    fs::remove_file(swap.staging().join("orch.db")).unwrap();
    symlink("missing", swap.staging().join("unknown")).unwrap();
    ended(&swap);
    fs::remove_dir(swap.replaced()).unwrap();
    ended(&swap);
    fs::remove_dir_all(swap.staging()).unwrap();
    ended(&swap);
    fs::remove_file(swap.root().join("orch.db")).unwrap();
    refused_read(&swap, &back, Command::Abandon);
    assert_parity(&swap, &plain);
}

#[tokio::test]
async fn archive_reads_refuse_the_layouts_plain_recovery_refuses() {
    for case in [
        "three places",
        "no place",
        "unknown staging",
        "unknown replaced",
        "wrong type",
        "no pre-restore",
    ] {
        let swap = Swap::new(false, with_sidecars).await;
        swap.traced(Some(26)).0.unwrap_err();
        let plain = swap.marker();
        match case {
            "three places" => private(&swap.root().join("generation"), b"synthetic"),
            "no place" => {
                absent(&swap.staging(), &["generation"]);
                absent(&swap.replaced(), &["generation"]);
            }
            "unknown staging" => private(&swap.staging().join("unknown"), b""),
            "unknown replaced" => private(&swap.replaced().join("unknown"), b""),
            "wrong type" => {
                fs::remove_dir_all(swap.staging().join("spool")).unwrap();
                private(&swap.staging().join("spool"), b"");
            }
            _ => fs::rename(swap.replaced(), swap.root().join("aside")).unwrap(),
        }
        assert_parity(&swap, &plain);
        let forward = archived(&plain);
        for version in [
            forward.clone(),
            forward.discovery().unwrap(),
            forward.back().unwrap(),
        ] {
            for command in [Command::Continue, Command::Abandon] {
                let read = read_archive(&swap, &version, command);
                assert!(read.is_err(), "{case} {command:?}: {read:?}");
            }
        }
    }
}

#[tokio::test]
async fn archive_and_plain_recovery_each_read_only_their_own_marker() {
    let swap = Swap::new(false, with_sidecars).await;
    swap.traced(Some(3)).0.unwrap_err();
    let plain = swap.marker();
    let forward = archived(&plain);
    let root = swap.fixture.data.root();
    let marker = swap.root().join(MARKER);
    let temporary = temporary(&swap, &"a".repeat(32));
    private(&temporary, &forward.encode().unwrap());

    for command in [Command::Continue, Command::Abandon] {
        stand(&swap, &plain.encode().unwrap());
        assert!(
            read_layout(root, command)
                .unwrap_err()
                .to_string()
                .ends_with("its format number is not an archive import's")
        );
        stand(&swap, &forward.encode().unwrap());
        assert!(
            admit(root, command)
                .unwrap_err()
                .to_string()
                .ends_with("its format number is an archive import's")
        );
    }

    let whole: serde_json::Value = serde_json::from_slice(&forward.encode().unwrap()).unwrap();
    let mut newer = whole.clone();
    newer["format"] = 3.into();
    let mut unbound = whole;
    unbound.as_object_mut().unwrap().remove("archive_sha256");
    for (value, reason) in [
        (newer, "a newer orch wrote it, in format 3"),
        (unbound, "it is not one archive marker"),
    ] {
        stand(&swap, &serde_json::to_vec(&value).unwrap());
        let before = snapshot(&swap.root());
        for command in [Command::Continue, Command::Abandon] {
            let error = read_layout(root, command).unwrap_err().to_string();
            assert!(error.ends_with(reason), "{error}");
        }
        assert_eq!(snapshot(&swap.root()), before);
    }

    // A temporary marker is never read for the standing one.
    fs::remove_file(&marker).unwrap();
    let before = snapshot(&swap.root());
    for command in [Command::Continue, Command::Abandon] {
        assert!(read_layout(root, command).unwrap().is_none());
    }
    assert_eq!(snapshot(&swap.root()), before);

    symlink(&temporary, &marker).unwrap();
    assert!(read_layout(root, Command::Continue).is_err());
    fs::remove_file(&marker).unwrap();
    fs::create_dir(&marker).unwrap();
    assert!(read_layout(root, Command::Continue).is_err());
}
