use super::*;
use orch_infra::data_dir::{DataDirError, Holder, LockKind};
use std::cell::RefCell;
use std::path::PathBuf;

struct Project {
    _temp: tempfile::TempDir,
    path: PathBuf,
    holder: Holder,
}

impl Project {
    fn new() -> Self {
        let temp = tempfile::tempdir().expect("invented project directory");
        let path = temp.path().join("data");
        Self {
            _temp: temp,
            path,
            holder: Holder {
                kind: LockKind::Restore,
                pid: std::process::id(),
                started_at: "2026-12-01T00:00:00Z".into(),
                binary_version: "invented".into(),
                executable: "offline route test".into(),
            },
        }
    }

    fn hold(&self) -> DataDir {
        DataDir::acquire(&self.path, &self.holder).expect("hold invented destination")
    }

    fn assert_locked(&self) {
        let error =
            DataDir::acquire_existing(&self.path, &self.holder).expect_err("contender must refuse");
        assert!(matches!(error, DataDirError::Held(_)), "{error:?}");
    }
}

#[test]
fn no_marker_and_plain_markers_keep_the_plain_results() {
    let project = Project::new();
    let held = project.hold();
    for action in [Action::Continue, Action::Abandon] {
        let none = recovery_route(&held, action, |_| Ok::<_, io::Error>(None));
        assert!(matches!(none, Ok(Route::Nothing)));
        let plain = recovery_route(&held, action, |_| Ok::<_, io::Error>(Some(Marker::Plain)));
        match (action, plain) {
            (Action::Continue, Ok(Route::Plain(routed, Action::Continue)))
            | (Action::Abandon, Ok(Route::Plain(routed, Action::Abandon))) => {
                assert!(std::ptr::eq(&held, routed));
            }
            _ => panic!("plain recovery must preserve the requested action"),
        }
    }
}

#[test]
fn archive_continue_and_abandon_keep_the_guard_from_admission() {
    let project = Project::new();
    let held = project.hold();
    for (marker, action) in [
        (Marker::Forward, Action::Continue),
        (Marker::Discovery, Action::Continue),
        (Marker::Forward, Action::Abandon),
        (Marker::Back, Action::Abandon),
    ] {
        let route = recovery_route(&held, action, |admitted| {
            assert!(std::ptr::eq(&held, admitted));
            project.assert_locked();
            Ok::<_, io::Error>(Some(marker))
        });
        match (action, route) {
            (Action::Continue, Ok(Route::Archive(routed, Action::Continue)))
            | (Action::Abandon, Ok(Route::Archive(routed, Action::Abandon))) => {
                assert!(std::ptr::eq(&held, routed));
                project.assert_locked();
            }
            _ => panic!("the admitted archive phase must route with the held guard"),
        }
    }
    drop(held);
    let _next = project.hold();
}

#[test]
fn archive_recovery_refuses_the_wrong_action() {
    let project = Project::new();
    let held = project.hold();
    let abandon = recovery_route(&held, Action::Abandon, |_| {
        Ok::<_, io::Error>(Some(Marker::Discovery))
    });
    assert!(matches!(abandon, Err(RecoveryRefusal::UseContinue)));
    let resume = recovery_route(&held, Action::Continue, |_| {
        Ok::<_, io::Error>(Some(Marker::Back))
    });
    assert!(matches!(resume, Err(RecoveryRefusal::UseAbandon)));
    project.assert_locked();
}

#[test]
fn unknown_and_malformed_markers_have_no_fallback_route() {
    let project = Project::new();
    let held = project.hold();
    for action in [Action::Continue, Action::Abandon] {
        // The real decoder is in storage. Here its refusals are boundary inputs.
        for message in ["a newer orch wrote it", "it is not one marker"] {
            let refusal = recovery_route(&held, action, |_| Err(io::Error::other(message)));
            assert!(matches!(
                refusal,
                Err(RecoveryRefusal::Marker(error)) if error.to_string() == message
            ));
        }
    }
}

#[test]
fn both_consent_forms_disclose_first_and_recheck_under_the_same_lock() {
    let project = Project::new();
    let held = project.hold();
    for yes in [false, true] {
        let steps = RefCell::new(Vec::new());
        confirm_destination(
            &held,
            yes,
            &mut |row| {
                project.assert_locked();
                let (step, answer) = match row {
                    RestorePreview::Workspaces(_) => ("list", false),
                    RestorePreview::Shown => ("shown", false),
                    RestorePreview::Question => ("question", true),
                    _ => panic!("unexpected disclosure"),
                };
                steps.borrow_mut().push(step);
                Ok(answer)
            },
            |admitted, show| {
                assert!(std::ptr::eq(&held, admitted));
                show(RestorePreview::Workspaces(&[]))?;
                Ok("invented destination")
            },
            |admitted| {
                assert!(std::ptr::eq(&held, admitted));
                project.assert_locked();
                steps.borrow_mut().push("recheck");
                Ok("invented destination")
            },
        )
        .expect("unchanged destination passes after consent");
        let expected: &[&str] = if yes {
            &["list", "shown", "recheck"]
        } else {
            &["list", "shown", "question", "recheck"]
        };
        assert_eq!(steps.into_inner(), expected);
    }
}

#[test]
fn decline_stops_before_destination_recheck() {
    let project = Project::new();
    let held = project.hold();
    let refusal = confirm_destination(
        &held,
        false,
        &mut |_| Ok(false),
        |_, _| Ok("invented destination"),
        |_| panic!("no recheck after a declined answer"),
    );
    assert!(matches!(refusal, Err(ConsentRefusal::Declined)));
}

#[test]
fn disclosure_error_stops_even_with_yes() {
    let project = Project::new();
    let held = project.hold();
    let refusal = confirm_destination(
        &held,
        true,
        &mut |_| Err(io::Error::other("display failed")),
        |_, show| {
            show(RestorePreview::Workspaces(&[]))?;
            Ok("invented destination")
        },
        |_| panic!("no recheck after a failed disclosure"),
    );
    assert!(matches!(
        refusal,
        Err(ConsentRefusal::Check(error)) if error.to_string() == "display failed"
    ));
}

#[test]
fn a_changed_or_unreadable_destination_refuses_after_consent() {
    let project = Project::new();
    let held = project.hold();
    for yes in [true, false] {
        let observation = project.path.join("invented-mapping");
        std::fs::write(&observation, "invented destination").expect("initial mapping");
        let stale = confirm_destination(
            &held,
            yes,
            &mut |row| {
                if matches!(row, RestorePreview::Question)
                    || (yes && matches!(row, RestorePreview::Shown))
                {
                    std::fs::write(&observation, "changed destination")?;
                }
                Ok(true)
            },
            |_, _| std::fs::read_to_string(&observation),
            |_| std::fs::read_to_string(&observation),
        );
        assert!(matches!(stale, Err(ConsentRefusal::Stale)));

        let unreadable = confirm_destination(
            &held,
            yes,
            &mut |_| Ok(true),
            |_, _| Ok("invented destination"),
            |_| Err(io::Error::other("destination recheck failed")),
        );
        assert!(matches!(
            unreadable,
            Err(ConsentRefusal::Check(error)) if error.to_string() == "destination recheck failed"
        ));
    }
}
