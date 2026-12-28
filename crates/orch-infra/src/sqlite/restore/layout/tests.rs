use super::*;
use crate::sqlite::restore::marker::{Confirmation, Direction};
use MemberState::*;
use std::os::unix::ffi::OsStringExt;

const LIVE: u8 = 1;
const STAGING: u8 = 2;
const ARCHIVED: u8 = 4;
const BLOBS: usize = 3;
const REPOS: usize = 4;

type Placements = [u8; MEMBERS.len()];

fn marker(full: bool, replaced: u8) -> Marker {
    let marker = Marker {
        format: 1,
        staging: "a".repeat(32),
        replaced_at: "20260101T000000.000000000Z".into(),
        backup: "synthetic-backup".into(),
        manifest_sha256: "b".repeat(64),
        destination_sha256: "f".repeat(64),
        lineage: "c".repeat(32),
        generation: "d".repeat(21),
        confirmation: Confirmation::Typed,
        direction: Direction::Forward,
        database_sha256: "e".repeat(64),
        replaced: std::array::from_fn(|index| replaced & (1 << index) != 0),
        staged: [true, false, false, full, full, true, true],
    };
    Marker::decode(&marker.encode().unwrap()).unwrap()
}

fn names(placements: Placements, place: u8) -> Vec<OsString> {
    MEMBERS
        .iter()
        .zip(placements)
        .filter(|&(_, mask)| mask & place != 0)
        .map(|(member, _)| OsString::from(member.name))
        .collect()
}

fn check(marker: &Marker, read: RecoveryRead, placements: Placements) -> Result<Classification> {
    classify(
        marker,
        read,
        Observed {
            live: &names(placements, LIVE),
            staging: Some(&names(placements, STAGING)),
            pre_restore: Some(&names(placements, ARCHIVED)),
        },
    )
}

#[test]
fn every_member_placement_mask_matches_the_table() {
    // Columns are absent, live, staging, live+staging, archived,
    // live+archived, staging+archived, and all three.
    for (replaced, staged, kept, expected) in [
        (
            true,
            true,
            false,
            [
                None,
                None,
                None,
                Some(ReplacedLive),
                None,
                Some(Installed),
                Some(ReplacedArchived),
                None,
            ],
        ),
        (
            true,
            false,
            false,
            [
                None,
                Some(ReplacedLive),
                None,
                None,
                Some(ReplacedArchived),
                None,
                None,
                None,
            ],
        ),
        (
            false,
            true,
            false,
            [
                None,
                Some(Installed),
                Some(Staged),
                None,
                None,
                None,
                None,
                None,
            ],
        ),
        (
            false,
            false,
            true,
            [Some(Kept), Some(Kept), None, None, None, None, None, None],
        ),
        (
            false,
            false,
            false,
            [Some(Absent), None, None, None, None, None, None, None],
        ),
    ] {
        for (mask, expected) in expected.into_iter().enumerate() {
            assert_eq!(
                member_state(
                    replaced,
                    staged,
                    kept,
                    (mask & 1 != 0, mask & 2 != 0, mask & 4 != 0),
                ),
                expected,
                "replaced={replaced} staged={staged} kept={kept} mask={mask:03b}"
            );
        }
    }
}

fn initial(marker: &Marker, kept_live: u8) -> Placements {
    std::array::from_fn(|index| {
        let old = marker.replaced[index]
            || (index == BLOBS && kept_live & 1 != 0)
            || (index == REPOS && kept_live & 2 != 0);
        (u8::from(old) * LIVE) | (u8::from(marker.staged[index]) * STAGING)
    })
}

fn mv(placements: &mut Placements, index: usize, from: u8, to: u8) {
    assert_ne!(placements[index] & from, 0);
    assert_eq!(placements[index] & to, 0);
    placements[index] ^= from | to;
}

type Rename = (usize, u8, u8, MemberState);
type Stop = (Placements, [MemberState; MEMBERS.len()]);

/// The renames of a forward restore in their order, and where each stop before,
/// between and after them leaves the members.
fn forward_stops(marker: &Marker, kept_live: u8) -> (Vec<Rename>, Vec<Stop>) {
    let mut places = initial(marker, kept_live);
    let mut states = std::array::from_fn(|index| {
        if !marker.staged[BLOBS] && matches!(index, BLOBS | REPOS) {
            Kept
        } else if marker.replaced[index] {
            ReplacedLive
        } else if marker.staged[index] {
            Staged
        } else {
            Absent
        }
    });
    let renames: Vec<_> = marker
        .replaced
        .iter()
        .enumerate()
        .filter(|&(_, replaced)| *replaced)
        .map(|(index, _)| (index, LIVE, ARCHIVED, ReplacedArchived))
        .chain(
            marker
                .staged
                .iter()
                .enumerate()
                .filter(|&(_, staged)| *staged)
                .map(|(index, _)| (index, STAGING, LIVE, Installed)),
        )
        .collect();
    let mut prefixes = vec![(places, states)];
    for &(index, from, to, state) in &renames {
        mv(&mut places, index, from, to);
        states[index] = state;
        prefixes.push((places, states));
    }
    (renames, prefixes)
}

fn assert_prefixes(marker: &Marker, kept_live: u8) {
    let (renames, prefixes) = forward_stops(marker, kept_live);

    // From every forward stop, undo the installed names and then the archived
    // names. A sync stop has the same membership as the adjacent rename prefix.
    for (stop, &(at_stop, expected)) in prefixes.iter().enumerate() {
        assert_eq!(
            check(marker, RecoveryRead::Forward, at_stop).unwrap(),
            Classification::Ordinary(expected),
            "forward stop {stop}, marker {marker:?}, kept_live {kept_live}"
        );
        let mut back = at_stop;
        for (index, &(member, from, to, _)) in renames[..stop].iter().enumerate().rev() {
            assert_eq!(
                check(marker, RecoveryRead::BackBeforeEnd, back).unwrap(),
                Classification::Ordinary(prefixes[index + 1].1),
                "back from stop {stop}, prefix {}, marker {marker:?}, kept_live {kept_live}",
                index + 1
            );
            mv(&mut back, member, to, from);
            assert_eq!(back, prefixes[index].0);
        }
        // At prefix zero the separate back-end check would take precedence.
        assert_eq!(back, prefixes[0].0);
    }
}

#[test]
fn every_full_restore_prefix_classifies_forward_and_back() {
    for replaced in 0..128 {
        assert_prefixes(&marker(true, replaced), 0);
    }
}

#[test]
fn every_database_only_prefix_keeps_both_directories_where_they_were() {
    for replaced in 0..128 {
        if replaced & ((1 << BLOBS) | (1 << REPOS)) == 0 {
            for kept_live in 0..4 {
                assert_prefixes(&marker(false, replaced), kept_live);
            }
        }
    }
}

#[test]
fn a_forward_read_accepts_only_the_stops_of_the_fixed_order() {
    let full = (0..128).map(|replaced| marker(true, replaced));
    let database_only = (0..128)
        .filter(|replaced| replaced & ((1 << BLOBS) | (1 << REPOS)) == 0)
        .map(|replaced| marker(false, replaced));
    for marker in full.chain(database_only) {
        let stops: Vec<_> = forward_stops(&marker, 0)
            .1
            .into_iter()
            .map(|(places, _)| places)
            .collect();
        // Each member in every place that some stop has it, so every mix of
        // members moved and not, in the order or out of it.
        let mut layouts = vec![[0; MEMBERS.len()]];
        for member in 0..MEMBERS.len() {
            let mut own: Vec<u8> = stops.iter().map(|places| places[member]).collect();
            own.dedup();
            layouts = layouts
                .iter()
                .flat_map(|&layout| {
                    own.iter().map(move |&mask| {
                        let mut layout = layout;
                        layout[member] = mask;
                        layout
                    })
                })
                .collect();
        }
        for places in layouts {
            assert_eq!(
                check(&marker, RecoveryRead::Forward, places).is_ok(),
                stops.contains(&places),
                "{places:?} {marker:?}"
            );
            // `--abandon` moves back in the reverse order, and its read keeps
            // the one rule across members: not installed beside replaced live.
            let installed = (0..MEMBERS.len())
                .any(|index| marker.staged[index] && places[index] & (LIVE | STAGING) == LIVE);
            let waiting = (0..MEMBERS.len())
                .any(|index| marker.replaced[index] && places[index] & ARCHIVED == 0);
            assert_eq!(
                check(&marker, RecoveryRead::BackBeforeEnd, places).is_ok(),
                !(installed && waiting),
                "{places:?} {marker:?}"
            );
        }
    }
}

#[test]
fn a_kept_name_in_either_scratch_directory_is_refused() {
    let marker = marker(false, 0b110_0111);
    let mut out = initial(&marker, 0);
    for (index, replaced) in marker.replaced.into_iter().enumerate() {
        if replaced {
            mv(&mut out, index, LIVE, ARCHIVED);
        }
    }
    // An all-out layout belongs to the ordinary table in both directions.
    for read in [RecoveryRead::Forward, RecoveryRead::BackBeforeEnd] {
        for member in [BLOBS, REPOS] {
            for mask in [STAGING, ARCHIVED, LIVE | STAGING, LIVE | ARCHIVED] {
                let mut tampered = out;
                tampered[member] = mask;
                let error = check(&marker, read, tampered).unwrap_err();
                assert!(error.to_string().contains(MEMBERS[member].name), "{error}");
            }
        }
    }
}

#[test]
fn a_marker_with_only_one_staged_directory_is_refused_before_classification() {
    for member in [BLOBS, REPOS] {
        let mut marker = marker(true, 0);
        marker.staged[member] = false;
        let error = check(&marker, RecoveryRead::Forward, initial(&marker, 0)).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("its staged is outside its bounds")
        );
    }
}

#[test]
fn only_scratch_names_are_restricted_to_members() {
    let marker = marker(true, 1);
    let places = initial(&marker, 0);
    let mut live = names(places, LIVE);
    let mut staging = names(places, STAGING);
    let archived = [OsString::from("unexpected-pre-restore")];
    let unknown = OsString::from_vec(vec![0xff]);
    live.extend([OsString::from("backups"), unknown.clone()]);
    let observed = Observed {
        live: &live,
        staging: Some(&staging),
        pre_restore: Some(&[]),
    };
    assert!(classify(&marker, RecoveryRead::Forward, observed).is_ok());

    let observed = Observed {
        live: &live,
        staging: Some(&staging),
        pre_restore: Some(&archived),
    };
    let error = classify(&marker, RecoveryRead::Forward, observed).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unexpected name in pre-restore: \"unexpected-pre-restore\"")
    );

    staging.push(unknown);
    let observed = Observed {
        live: &live,
        staging: Some(&staging),
        pre_restore: Some(&[]),
    };
    let error = classify(&marker, RecoveryRead::Forward, observed).unwrap_err();
    assert!(error.to_string().contains("unexpected name in staging"));
}

#[test]
fn installed_members_require_all_replaced_members_out() {
    for (old_index, reason) in [
        (0, "spool is installed while replaced orch.db is still live"),
        (1, "orch.db-wal is live beside installed spool"),
        (2, "orch.db-shm is live beside installed spool"),
    ] {
        let marker = marker(true, 1 << old_index);
        let mut places = initial(&marker, 0);
        mv(&mut places, 5, STAGING, LIVE);
        for read in [RecoveryRead::Forward, RecoveryRead::BackBeforeEnd] {
            let error = check(&marker, read, places).unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
        }
    }
}

#[test]
fn an_installed_database_beside_any_replaced_member_still_live_is_refused() {
    for old in [BLOBS, REPOS, 5, 6] {
        let marker = marker(true, 1 | (1 << old));
        let mut places = initial(&marker, 0);
        mv(&mut places, 0, LIVE, ARCHIVED);
        mv(&mut places, 0, STAGING, LIVE);
        let name = MEMBERS[old].name;
        let reason = format!(
            "restore layout refused: orch.db is installed while replaced {name} is still live"
        );

        for read in [RecoveryRead::Forward, RecoveryRead::BackBeforeEnd] {
            assert_eq!(
                check(&marker, read, places).map_err(|error| error.to_string()),
                Err(reason.clone()),
                "{read:?}: {name} still live"
            );
        }

        mv(&mut places, old, LIVE, ARCHIVED);
        for read in [RecoveryRead::Forward, RecoveryRead::BackBeforeEnd] {
            let result = check(&marker, read, places);
            assert!(
                matches!(result, Ok(Classification::Ordinary(_))),
                "{read:?}: {name} moved aside: {result:?}"
            );
        }
    }
}

#[test]
fn missing_forward_staging_routes_to_final_validation_only_with_a_valid_marker() {
    let mut marker = marker(true, 1);
    let live = ["orch.db", "blobs", "repos", "spool", "generation"].map(OsString::from);
    let archived = [OsString::from("orch.db")];
    let missing_staging = || Observed {
        live: &live,
        staging: None,
        pre_restore: Some(&archived),
    };

    assert_eq!(
        classify(&marker, RecoveryRead::Forward, missing_staging()).unwrap(),
        Classification::ForwardStagingMissing
    );

    marker.staged[BLOBS] = false;
    let error = classify(&marker, RecoveryRead::Forward, missing_staging()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("restore marker refused: its staged is outside its bounds"),
        "{error}"
    );
}

fn archived(marker: &Marker) -> ArchiveMarker {
    ArchiveMarker::new(marker.clone(), "prj_test1", &"f".repeat(64)).unwrap()
}

#[test]
fn an_archive_marker_has_the_plain_table() {
    let markers = (0..128).flat_map(|replaced| {
        let database_only = replaced & ((1 << BLOBS) | (1 << REPOS)) == 0;
        std::iter::once(marker(true, replaced))
            .chain(database_only.then(|| marker(false, replaced)))
    });
    for plain in markers {
        let archive = archived(&plain);
        let moved = std::array::from_fn(|index| {
            (u8::from(plain.staged[index]) * LIVE) | (u8::from(plain.replaced[index]) * ARCHIVED)
        });
        // Every place of each member in turn, the others as the restore found
        // them and as it leaves them.
        for base in [initial(&plain, 0), moved] {
            for member in 0..MEMBERS.len() {
                for mask in 0..8 {
                    let mut places: Placements = base;
                    places[member] = mask;
                    for read in [RecoveryRead::Forward, RecoveryRead::BackBeforeEnd] {
                        let observed = Observed {
                            live: &names(places, LIVE),
                            staging: Some(&names(places, STAGING)),
                            pre_restore: Some(&names(places, ARCHIVED)),
                        };
                        assert_eq!(
                            classify_archive(&archive, read, observed)
                                .map_err(|error| error.to_string()),
                            check(&plain, read, places).map_err(|error| error.to_string()),
                            "{read:?} {places:?} {plain:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn an_archive_marker_leaves_missing_directories_outside_the_table_too() {
    let plain = marker(false, 1);
    let archive = archived(&plain);
    let places = initial(&plain, 0);
    let live = names(places, LIVE);
    let staging = names(places, STAGING);
    let missing_staging = || Observed {
        live: &live,
        staging: None,
        pre_restore: Some(&[]),
    };
    assert_eq!(
        classify_archive(&archive, RecoveryRead::Forward, missing_staging()).unwrap(),
        Classification::ForwardStagingMissing
    );
    let error = classify_archive(&archive, RecoveryRead::BackBeforeEnd, missing_staging())
        .unwrap_err()
        .to_string();
    assert!(
        error.ends_with("staging is absent before abandonment has ended"),
        "{error}"
    );

    let observed = Observed {
        live: &live,
        staging: Some(&staging),
        pre_restore: None,
    };
    let error = classify_archive(&archive, RecoveryRead::Forward, observed)
        .unwrap_err()
        .to_string();
    assert!(
        error.ends_with("the pre-restore directory is absent"),
        "{error}"
    );
}

#[test]
fn missing_directories_are_decided_outside_the_table() {
    let marker = marker(false, 1);
    let places = initial(&marker, 0);
    let live = names(places, LIVE);
    let staging = names(places, STAGING);

    // The observation is deliberately unfinished. Missing forward staging
    // routes to final validation, without itself accepting that layout.
    let missing_staging = || Observed {
        live: &live,
        staging: None,
        pre_restore: Some(&[]),
    };
    assert_eq!(
        classify(&marker, RecoveryRead::Forward, missing_staging()).unwrap(),
        Classification::ForwardStagingMissing
    );
    let error = classify(&marker, RecoveryRead::BackBeforeEnd, missing_staging()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("staging is absent before abandonment has ended")
    );

    let observed = Observed {
        live: &live,
        staging: Some(&staging),
        pre_restore: None,
    };
    let error = classify(&marker, RecoveryRead::Forward, observed).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the pre-restore directory is absent")
    );

    let observed = Observed {
        live: &live,
        staging: Some(&[]),
        pre_restore: Some(&[]),
    };
    let error = classify(&marker, RecoveryRead::Forward, observed).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unexpected placement for orch.db")
    );
}
