use super::*;
use orch_core::store::{Caller, Principal};

fn scope(project: &str, identity: &str) -> RequestScope {
    RequestScope::of(
        &Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: identity.into(),
            },
        },
        "invented-attach-key",
    )
    .expect("synthetic request scope")
}

#[tokio::test]
async fn in_flight_delivery_refuses_with_retryable_certainty_but_replays_first() {
    let keys = InFlightKeys::default();
    let first = scope("project", "first");
    let second = scope("project", "second");
    let other_project = scope("other", "first");
    let Ok(Admission::New(Some(reservation))) = keys
        .admit(Some(&first), |_| async { Ok(KeyCheck::New) })
        .await
    else {
        panic!("first delivery must receive the reservation");
    };
    let mut checks = 0;
    let Err(error) = keys
        .admit(Some(&second), |actual| {
            assert_eq!(actual, second);
            checks += 1;
            async { Ok(KeyCheck::New) }
        })
        .await
    else {
        panic!("an overlapping delivery must be refused");
    };
    assert_eq!(checks, 1);
    assert_eq!(error.code, ErrorCode::Overloaded);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert!(matches!(
        keys.admit(Some(&first), |_| async { Ok(KeyCheck::Replay("body".into())) }).await,
        Ok(Admission::Replay(Executed::Replayed(Some(body)))) if body == "body"
    ));
    assert!(matches!(
        keys.admit(Some(&first), |_| async {
            Ok(KeyCheck::ReplayWithoutResult)
        })
        .await,
        Ok(Admission::Replay(Executed::Replayed(None)))
    ));
    let Err(error) = keys
        .admit(Some(&first), |_| async { Ok(KeyCheck::Mismatch) })
        .await
    else {
        panic!("mismatch must be refused before reservation");
    };
    assert_eq!(error.code, ErrorCode::Conflict);
    assert!(matches!(
        keys.admit(Some(&other_project), |_| async { Ok(KeyCheck::New) })
            .await,
        Ok(Admission::New(Some(_)))
    ));
    drop(reservation);
    assert!(matches!(
        keys.admit(Some(&second), |_| async { Ok(KeyCheck::New) })
            .await,
        Ok(Admission::New(Some(_)))
    ));
}

#[tokio::test]
async fn delayed_new_snapshot_is_rechecked_after_the_winning_delivery_releases() {
    let keys = InFlightKeys::default();
    let scope = scope("project", "owner");
    let (snapshot, observed) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let mut snapshot = Some((snapshot, released));
    let delayed = keys.admit(Some(&scope), |actual| {
        assert_eq!(actual, scope);
        let first = snapshot.take();
        async {
            match first {
                Some((snapshot, released)) => {
                    snapshot.send(()).expect("winner awaits initial snapshot");
                    released.await.expect("winner has released the key");
                    Ok(KeyCheck::New)
                }
                None => Ok(KeyCheck::Replay("winner".into())),
            }
        }
    });
    let winner = async {
        observed.await.expect("delayed delivery observed New");
        let Ok(Admission::New(Some(reservation))) = keys
            .admit(Some(&scope), |_| async { Ok(KeyCheck::New) })
            .await
        else {
            panic!("winner must acquire the free key");
        };
        drop(reservation);
        release.send(()).expect("delayed delivery awaits release");
    };
    let (decision, ()) = tokio::join!(delayed, winner);
    assert!(matches!(
        decision,
        Ok(Admission::Replay(Executed::Replayed(Some(body)))) if body == "winner"
    ));
    assert!(keys.reserve(&scope).is_ok(), "recheck replay released key");
}

#[tokio::test]
async fn cancelled_recheck_releases_the_unsubmitted_reservation() {
    let keys = InFlightKeys::default();
    let scope = scope("project", "owner");
    let (rechecking, began_recheck) = tokio::sync::oneshot::channel();
    let mut rechecking = Some(rechecking);
    let mut initial = true;
    tokio::select! {
        result = keys.admit(Some(&scope), |_| {
            let first = std::mem::take(&mut initial);
            if !first {
                rechecking
                    .take()
                    .expect("recheck runs once")
                    .send(())
                    .expect("test awaits recheck");
            }
            async move {
                if first {
                    return Ok(KeyCheck::New);
                }
                std::future::pending().await
            }
        }) => {
            let _ = result;
            panic!("request should remain in the recheck");
        }
        observed = began_recheck => {
            observed.expect("reservation is held in recheck");
        }
    }
    assert!(
        keys.reserve(&scope).is_ok(),
        "cancelled request released key"
    );
}

#[test]
fn namespace_does_not_depend_on_the_ticket_table_or_suffix() {
    let staged = Path::new("/synthetic-run/staged");
    let transfers = Path::new("/synthetic-run/transfers");
    let route = |paths: &[&str]| {
        classify(
            &paths.iter().map(PathBuf::from).collect::<Vec<_>>(),
            staged,
            transfers,
        )
    };
    assert_eq!(
        route(&["/synthetic-run/staged/missing-ticket"]).expect("reserved without a lookup"),
        SourceKind::Ticket,
    );
    assert_eq!(
        route(&["/project/ordinary.png"]).expect("ordinary PNG name"),
        SourceKind::Ordinary,
    );
    for paths in [
        vec![
            "/synthetic-run/staged/missing-ticket",
            "/project/ordinary.png",
        ],
        vec!["/synthetic-run/transfers/stale"],
        vec!["/outside/../synthetic-run/staged/missing-ticket"],
        vec!["/synthetic-run/staged/../regular"],
        vec!["relative.png"],
    ] {
        assert!(route(&paths).is_err(), "{paths:?}");
    }
}

#[test]
fn ordinary_names_keep_spelling_order_and_both_paths_on_a_collision() {
    let paths = ["/a/Second.png", "/a/First.png"].map(PathBuf::from);
    assert_eq!(
        ordinary_names(&paths).expect("two ordered names"),
        ["Second.png", "First.png"]
    );
    for paths in [["/a/Ä.png", "/b/ä.png"], ["/a/ä.png", "/a/ä.png"]] {
        let error = ordinary_names(&paths.map(PathBuf::from)).expect_err("duplicate");
        assert_eq!(
            error.message.as_str(),
            format!(
                "Duplicate attachment name: ä.png ({}, {})",
                paths[0], paths[1]
            )
        );
    }
    let long = PathBuf::from("/a").join("ö".repeat(129));
    assert!(ordinary_names(&[long]).is_err());
}
