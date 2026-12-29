//! Ticket custody over an invented data directory. No runtime is started.
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::WriteWork;
use orch_infra::data_dir::staging::Staging;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{StagingChanges, Tickets, TransferRoot};
use crate::ops::write_evidence;

const SESSION: u64 = 7;
const IMAGE: &[u8] = b"\x89PNG\r\n\x1a\ninvented";

struct Staged {
    changes: Arc<StagingChanges>,
    paths: Vec<PathBuf>,
    _data: Arc<DataDir>,
    _project: tempfile::TempDir,
}

fn staged() -> Staged {
    let project = tempfile::tempdir().expect("new invented project");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = Arc::new(
        DataDir::acquire(&project.path().join("data"), &holder)
            .expect("hold invented data directory"),
    );
    let scratch = Staging::recover(&data).expect("prepare invented scratch");
    let changes = Arc::new(StagingChanges::default());
    let path = {
        let mut table = changes.transfers.lock().expect("table");
        let token = table
            .begin(
                SESSION,
                serde_json::from_value(json!({
                    "purpose": "clipboard_image", "total_bytes": IMAGE.len(),
                }))
                .expect("invented transfer"),
                TransferRoot::Native(&scratch),
            )
            .expect("begin")
            .token;
        table
            .chunk(
                SESSION,
                serde_json::from_value(json!({
                    "token": token, "n": 0, "data_base64": STANDARD.encode(IMAGE),
                }))
                .expect("invented chunk"),
            )
            .expect("chunk");
        table
            .finish(
                SESSION,
                serde_json::from_value(json!({
                    "token": token, "sha256": format!("{:x}", Sha256::digest(IMAGE)),
                }))
                .expect("invented seal"),
            )
            .expect("finish");
        table
            .stage_image(SESSION, &token, TransferRoot::Native(&scratch), || {
                "img_invented".into()
            })
            .expect("stage")
            .path
            .into_path_buf()
    };
    Staged {
        changes,
        paths: vec![path],
        _data: data,
        _project: project,
    }
}

impl Staged {
    fn take(&self) -> Result<Tickets, String> {
        self.changes
            .reserve_images(SESSION, &self.paths, vec!["image.png".into()])
            .map(|(tickets, images)| {
                assert_eq!(images, [("image.png".to_owned(), IMAGE.to_vec())]);
                tickets
            })
            .map_err(|error| error.message.to_string())
    }

    fn assert_reusable(&self) {
        drop(self.take().expect("the ticket is back with its session"));
    }

    fn assert_held(&self) {
        assert_eq!(
            self.take().err().expect("still consumed"),
            "staged attachment has an unsettled write"
        );
    }

    fn assert_gone(&self) {
        assert_eq!(
            self.take().err().expect("retired"),
            "staged attachment does not exist in this session"
        );
    }
}

fn work() -> WriteWork {
    Box::new(|_| Ok(()))
}

#[test]
fn a_ticket_that_was_never_submitted_comes_back() {
    let staged = staged();
    let tickets = staged.take().expect("consume");
    staged.assert_held();
    drop(tickets);
    staged.assert_reusable();
}

#[test]
fn only_a_callback_that_can_never_run_gives_an_unsettled_ticket_back() {
    let staged = staged();
    let mut tickets = staged.take().expect("consume");
    let (submitted, witness) = write_evidence::witnessed(work());
    tickets.submit(witness);
    // The writer may still run it.
    drop(tickets);
    staged.assert_held();
    drop(submitted);
    staged.assert_held();

    let staged = self::staged();
    let mut tickets = staged.take().expect("consume");
    let (refused, witness) = write_evidence::witnessed(work());
    tickets.submit(witness);
    drop(refused);
    drop(tickets);
    staged.assert_reusable();
}

#[test]
fn a_known_outcome_retires_or_returns_the_ticket() {
    for (committed, applied) in [(true, true), (true, false), (false, true), (false, false)] {
        let staged = staged();
        let mut tickets = staged.take().expect("consume");
        let (_submitted, witness) = write_evidence::witnessed(work());
        tickets.submit(witness);
        tickets.applied().store(applied, Ordering::SeqCst);
        tickets.settle(committed);
        if committed && applied {
            staged.assert_gone();
        } else {
            staged.assert_reusable();
        }
    }
}

#[test]
fn an_outcome_after_session_retirement_changes_nothing() {
    for committed in [true, false] {
        let staged = staged();
        let tickets = staged.take().expect("consume");
        tickets.applied().store(true, Ordering::SeqCst);
        staged.changes.remove_session(SESSION);
        tickets.settle(committed);
        staged.assert_gone();
    }
}
