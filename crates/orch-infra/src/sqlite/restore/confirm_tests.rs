//! R78's listing and confirmation. Invented data only.
use super::super::confirm::{
    Confirmed, Consent, HistoryMark, Identity, Preview, Refusal, ReplacedState, Token, confirm,
    stage,
};
use super::super::marker::Confirmation;
use super::*;
use rusqlite::config::DbConfig;

/// Three identities and four tokens in the backup, of which one identity and two
/// tokens are not enabled.
const ENABLED: &str = "
    INSERT INTO identities(id,kind,name,enabled,created_at,disabled_at,revision) VALUES
      ('svc','service','Synthetic service',1,0,NULL,1),
      ('off','service','Disabled service',0,0,1,1);
    INSERT INTO identity_tokens(id,identity_id,token_sha256,allows_destructive,label,created_at,
      expires_at,revoked_at) VALUES
      ('tkn_kept','svc','hash-kept',1,'ci',0,42,NULL),
      ('tkn_later','local_worker','hash-later',0,NULL,0,NULL,NULL),
      ('tkn_revoked','svc','hash-revoked',0,NULL,0,NULL,7),
      ('tkn_of_off','off','hash-off',0,NULL,0,NULL,NULL);
";

async fn with_identities() -> Fixture {
    let mut fixture = Fixture::new().await;
    fixture.tamper(ENABLED);
    fixture.write_manifest("full");
    fixture
}

/// Change the replaced state and leave the change in its log alone, as a daemon
/// that did not close its database does.
fn change_live(fixture: &Fixture, sql: &str) {
    let conn = Connection::open(fixture.data.database_path()).unwrap();
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
        .unwrap();
    conn.execute_batch(sql).unwrap();
    conn.close().unwrap();
    let log = fixture.root().join("orch.db-wal");
    assert!(
        fs::metadata(log).unwrap().len() > 0,
        "nothing is in the log"
    );
}

/// One call of [`confirm`] or [`stage`] over `fixture`'s backup.
fn with_backup<T>(
    fixture: &Fixture,
    adjust: impl FnOnce(&mut Preconditions<'_>),
    call: impl FnOnce(&Preconditions<'_>, &Path) -> T,
) -> T {
    let backup = ConfinedDir::open(&fixture.backup).unwrap();
    let files: Vec<_> = fixture
        .files
        .iter()
        .map(|(name, size, sha256)| Entry {
            name,
            size: *size,
            sha256,
        })
        .collect();
    let mut pre = Preconditions {
        backup: &backup,
        kind: fixture.kind,
        schema_version: fixture.schema as u32,
        files: &files,
        task_ids_and_workspaces_checked: true,
        no_recorded_process_alive: true,
        confirmed: true,
        space_checked: true,
        generations: Generations {
            replaced_file: 3,
            replaced_database: 7,
            backup: 5,
        },
    };
    adjust(&mut pre);
    call(&pre, &fixture.backup)
}

#[derive(Debug, Default)]
struct Shown {
    replaced: Option<ReplacedState>,
    identities: Vec<Identity>,
    tokens: Vec<Token>,
}

impl Shown {
    fn record(&mut self, entry: Preview) {
        match entry {
            Preview::State(state) => self.replaced = Some(state),
            Preview::Warning(_) => {}
            Preview::Identity(row) => self.identities.push(row),
            Preview::Token(row) => self.tokens.push(row),
        }
    }
}

/// Confirm into `data` with `--yes`, and keep what was shown.
fn agreed_into(data: &DataDir, fixture: &Fixture) -> (Confirmed, Shown) {
    with_backup(
        fixture,
        |_| {},
        |pre, backup| {
            let mut shown = Shown::default();
            let confirmed = confirm(
                data,
                pre,
                backup,
                &mut |entry| {
                    shown.record(entry);
                    Ok(())
                },
                Consent::Flag,
            )
            .unwrap();
            (confirmed, shown)
        },
    )
}

fn agreed(fixture: &Fixture) -> (Confirmed, Shown) {
    agreed_into(&fixture.data, fixture)
}

fn stage_into(
    data: &DataDir,
    fixture: &Fixture,
    confirmed: Confirmed,
) -> std::result::Result<Staged, Refusal> {
    with_backup(
        fixture,
        |_| {},
        |pre, backup| stage(data, pre, backup, confirmed, NOW),
    )
}

/// Compare all members, including the presence and contents of each sidecar.
fn everything(fixture: &Fixture) -> [BTreeMap<PathBuf, (u32, Vec<u8>)>; 2] {
    [tree(&fixture.root()), tree(&fixture.backup)]
}

fn identity(id: &str, kind: &str, name: &str, disabled_or_revoked: bool) -> Identity {
    Identity {
        id: id.into(),
        kind: kind.into(),
        name: name.into(),
        mark: if disabled_or_revoked {
            HistoryMark::DisabledOrRevoked
        } else {
            HistoryMark::Unmarked
        },
    }
}

fn token(id: &str, identity_id: &str, disabled_or_revoked: bool) -> Token {
    Token {
        id: id.into(),
        identity_id: identity_id.into(),
        label: None,
        allows_destructive: false,
        expires_at: None,
        mark: if disabled_or_revoked {
            HistoryMark::DisabledOrRevoked
        } else {
            HistoryMark::Unmarked
        },
    }
}

fn kept_token(disabled_or_revoked: bool) -> Token {
    Token {
        label: Some("ci".into()),
        allows_destructive: true,
        expires_at: Some(42),
        ..token("tkn_kept", "svc", disabled_or_revoked)
    }
}

#[tokio::test]
async fn restore_lists_reenabled_identities_and_tokens() {
    let fixture = with_identities().await;
    // The replaced state has since revoked one token and disabled the worker.
    change_live(
        &fixture,
        "INSERT INTO identities(id,kind,name,created_at,revision)
           VALUES('svc','service','Synthetic service',0,1);
         INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at,revoked_at)
           VALUES('renamed','svc','hash-kept',0,9);
         UPDATE identities SET enabled=0, disabled_at=9 WHERE id='local_worker';",
    );
    // A read-only SQLite connection in normal locking mode would create this
    // sidecar to recover the WAL index. The preview must leave it absent.
    absent(&fixture.root(), &["orch.db-shm"]);
    let before = everything(&fixture);

    let (_, plan) = agreed(&fixture);

    assert_eq!(plan.replaced, Some(ReplacedState::Read));
    assert_eq!(
        plan.identities,
        [
            identity("local_owner", "owner", "Local owner", false),
            identity("local_worker", "worker", "Local worker", true),
            identity("svc", "service", "Synthetic service", false),
        ]
    );
    // `tkn_kept` is marked by its hash, `tkn_later` by its identity.
    assert_eq!(
        plan.tokens,
        [kept_token(true), token("tkn_later", "local_worker", true)]
    );
    assert_eq!(everything(&fixture), before);
}

#[tokio::test]
async fn unreadable_history_marks_every_row_and_warns_before_the_list_and_question() {
    let fixture = with_identities().await;
    fs::write(fixture.data.database_path(), b"not a database").unwrap();
    absent(&fixture.root(), &["orch.db-wal", "orch.db-shm"]);
    let before = everything(&fixture);
    with_backup(
        &fixture,
        |_| {},
        |pre, backup| {
            let shown = std::cell::RefCell::new(Vec::new());
            confirm(
                &fixture.data,
                pre,
                backup,
                &mut |entry| {
                    shown.borrow_mut().push(entry);
                    Ok(())
                },
                Consent::Typed(&mut || {
                    let shown = shown.borrow();
                    let [
                        Preview::State(ReplacedState::Unreadable),
                        Preview::Warning(first),
                        rows @ ..,
                        Preview::Warning(last),
                    ] = shown.as_slice()
                    else {
                        panic!("expected warnings on both sides of the preview");
                    };
                    assert_eq!(first, last);
                    assert!(first.contains("could not be read"));
                    assert_eq!(rows.len(), 5);
                    for row in rows {
                        let mark = match row {
                            Preview::Identity(row) => row.mark,
                            Preview::Token(row) => row.mark,
                            _ => panic!("expected a preview row"),
                        };
                        assert_eq!(mark, HistoryMark::Unknown);
                        assert_eq!(
                            mark.text(),
                            Some("unknown, may have been disabled or revoked")
                        );
                    }
                    Ok(true)
                }),
            )
            .unwrap();
        },
    );
    assert_eq!(everything(&fixture), before);

    let empty = acquire(&fixture.temp.path().join("fresh"));
    let (_, plan) = agreed_into(&empty, &fixture);
    assert_eq!(plan.replaced, Some(ReplacedState::Absent));
    assert_eq!(plan.identities.len(), 3);
    assert!(
        plan.identities
            .iter()
            .all(|row| row.mark == HistoryMark::Unmarked)
    );
    assert!(
        plan.tokens
            .iter()
            .all(|row| row.mark == HistoryMark::Unmarked)
    );
    assert!(!empty.database_path().exists());
}

fn absent(root: &Path, names: &[&str]) {
    for name in names {
        match fs::remove_file(root.join(name)) {
            Ok(()) => {}
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
        }
    }
}

#[tokio::test]
async fn restore_without_confirmation_changes_nothing() {
    // Cover the valid backup with both a missing and a pre-existing WAL index.
    for (database_only, has_shm) in [(false, false), (false, true), (true, false), (true, true)] {
        let fixture = if database_only {
            Fixture::database_only().await
        } else {
            with_identities().await
        };
        change_live(
            &fixture,
            "UPDATE identities SET enabled=0 WHERE id='local_worker'",
        );
        let shm = fixture.root().join("orch.db-shm");
        if has_shm {
            fs::write(shm, b"synthetic stale shared memory").unwrap();
        } else {
            absent(&fixture.root(), &["orch.db-shm"]);
        }
        let before = everything(&fixture);
        with_backup(
            &fixture,
            |_| {},
            |pre, backup| {
                let mut steps = Vec::new();
                let attempt = |consent: Consent<'_>, steps: &mut Vec<&'static str>| {
                    confirm(
                        &fixture.data,
                        pre,
                        backup,
                        &mut |entry| {
                            match entry {
                                Preview::State(ReplacedState::Read) => steps.push("show"),
                                Preview::Identity(row) if row.id == "local_worker" => {
                                    assert_eq!(row.mark, HistoryMark::DisabledOrRevoked);
                                }
                                _ => {}
                            }
                            Ok(())
                        },
                        consent,
                    )
                    .unwrap_err()
                };

                let refusal = attempt(Consent::Missing, &mut steps);
                assert!(matches!(refusal, Refusal::NoTerminal), "{refusal}");
                assert_eq!(refusal.exit_code(), Some(2));
                let refusal = attempt(Consent::Typed(&mut || Ok(false)), &mut steps);
                assert!(matches!(refusal, Refusal::Declined), "{refusal}");
                assert_eq!(refusal.exit_code(), None);
                let unread = &mut || Err(io::Error::other("synthetic"));
                let refusal = attempt(Consent::Typed(unread), &mut steps);
                assert!(matches!(refusal, Refusal::Answer(_)), "{refusal}");
                assert_eq!(steps, ["show", "show", "show"]);

                // A list that could not be shown is never confirmed.
                let mut asked = false;
                let mut ask = || {
                    asked = true;
                    Ok(true)
                };
                for consent in [Consent::Flag, Consent::Typed(&mut ask)] {
                    let refusal = confirm(
                        &fixture.data,
                        pre,
                        backup,
                        &mut |_| Err(io::ErrorKind::BrokenPipe.into()),
                        consent,
                    )
                    .unwrap_err();
                    assert!(matches!(refusal, Refusal::Answer(_)), "{refusal}");
                }
                assert!(!asked);
            },
        );
        assert_eq!(
            everything(&fixture),
            before,
            "database only {database_only}"
        );
    }
}

#[tokio::test]
async fn an_empty_database_with_a_wal_is_unreadable_and_the_wal_is_untouched() {
    let fixture = with_identities().await;
    change_live(
        &fixture,
        "UPDATE identities SET enabled=0 WHERE id='local_worker'",
    );
    fs::write(fixture.data.database_path(), b"").unwrap();
    absent(&fixture.root(), &["orch.db-shm"]);
    let before = everything(&fixture);

    let (_, shown) = agreed(&fixture);

    assert_eq!(shown.replaced, Some(ReplacedState::Unreadable));
    assert_eq!(everything(&fixture), before);
}

#[tokio::test]
async fn a_confirmation_stages_the_plan_it_was_given_and_says_how_it_was_given() {
    let fixture = with_identities().await;
    let confirmed = with_backup(
        &fixture,
        |_| {},
        |pre, backup| {
            confirm(
                &fixture.data,
                pre,
                backup,
                &mut |_| Ok(()),
                Consent::Typed(&mut || Ok(true)),
            )
            .unwrap()
        },
    );
    assert_eq!(confirmed.confirmation(), Confirmation::Typed);
    let staged = stage_into(&fixture.data, &fixture, confirmed).unwrap();
    assert!(fixture.root().join(&staged.directory).is_dir());
    // One above the highest of `with_backup`'s three records, as `stage` alone.
    assert_eq!(staged.number, 8);

    let (confirmed, _) = agreed(&fixture);
    assert_eq!(confirmed.confirmation(), Confirmation::Yes);
}

#[tokio::test]
async fn a_confirmation_does_not_stand_in_for_the_other_checks_of_step_one() {
    let fixture = with_identities().await;
    let (confirmed, _) = agreed(&fixture);
    let before = everything(&fixture);
    let refusal = with_backup(
        &fixture,
        |pre| pre.confirmed = false,
        |pre, backup| stage(&fixture.data, pre, backup, confirmed, NOW).unwrap_err(),
    );
    assert!(refusal.to_string().contains("restore step 1"), "{refusal}");
    assert_eq!(everything(&fixture), before);
}

#[track_caller]
fn assert_stale(data: &DataDir, fixture: &Fixture, confirmed: Confirmed) {
    let root = data.database_path().parent().unwrap().to_owned();
    let before = (tree(&root), tree(&fixture.backup));
    let refusal = stage_into(data, fixture, confirmed).unwrap_err();
    assert!(matches!(refusal, Refusal::Stale), "{refusal}");
    let after = (tree(&root), tree(&fixture.backup));
    assert_eq!(after, before);
}

#[tokio::test]
async fn a_confirmation_of_another_plan_is_refused_before_anything_is_written() {
    // The replaced state revoked a token after the list was shown. The
    // changed row reaches only the log. Try both WAL-index presence states.
    for has_shm in [false, true] {
        let fixture = with_identities().await;
        let (confirmed, _) = agreed(&fixture);
        change_live(
            &fixture,
            "INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at,revoked_at)
               VALUES('tkn_later','local_worker','hash-later',0,9);",
        );
        if has_shm {
            fs::write(
                fixture.root().join("orch.db-shm"),
                b"synthetic stale shared memory",
            )
            .unwrap();
        } else {
            absent(&fixture.root(), &["orch.db-shm"]);
        }
        assert_stale(&fixture.data, &fixture, confirmed);
    }

    // The replaced state can no longer be read.
    let fixture = with_identities().await;
    let (confirmed, _) = agreed(&fixture);
    absent(&fixture.root(), &["orch.db-wal", "orch.db-shm"]);
    fs::write(fixture.data.database_path(), b"not a database").unwrap();
    assert_stale(&fixture.data, &fixture, confirmed);

    // The backup is another one, whose list reads the same.
    let mut fixture = with_identities().await;
    let (confirmed, shown) = agreed(&fixture);
    fixture.tamper("UPDATE projects SET name='renamed'");
    fixture.write_manifest("full");
    assert_eq!(agreed(&fixture).1.identities, shown.identities);
    assert_stale(&fixture.data, &fixture, confirmed);

    // The destination is another one, in the same state.
    let fixture = with_identities().await;
    let [first, second] = ["first", "second"].map(|name| acquire(&fixture.temp.path().join(name)));
    let (confirmed, _) = agreed_into(&first, &fixture);
    assert_stale(&second, &fixture, confirmed);
}

#[tokio::test]
async fn no_database_is_opened_while_a_restore_marker_stands() {
    let fixture = with_identities().await;
    let (confirmed, _) = agreed(&fixture);
    fs::write(fixture.root().join("restore-in-progress"), b"synthetic").unwrap();
    let before = everything(&fixture);
    let refusal = with_backup(
        &fixture,
        |_| {},
        |pre, backup| {
            confirm(
                &fixture.data,
                pre,
                backup,
                &mut |_| panic!("a list was shown"),
                Consent::Flag,
            )
            .unwrap_err()
        },
    );
    assert!(
        refusal.to_string().contains("unfinished restore"),
        "{refusal}"
    );
    let refusal = stage_into(&fixture.data, &fixture, confirmed).unwrap_err();
    assert!(
        refusal.to_string().contains("unfinished restore"),
        "{refusal}"
    );
    assert_eq!(everything(&fixture), before);
}

#[tokio::test]
async fn the_list_is_read_from_the_verified_backup_and_no_other_path() {
    let fixture = with_identities().await;
    let other = with_identities().await;
    let refusal = with_backup(
        &fixture,
        |_| {},
        |pre, _| {
            confirm(
                &fixture.data,
                pre,
                &other.backup,
                &mut |_| panic!("a list was shown"),
                Consent::Flag,
            )
            .unwrap_err()
        },
    );
    assert!(refusal.to_string().contains("not the backup"), "{refusal}");

    // A database that no longer matches its manifest row is not listed.
    let conn = Connection::open(fixture.backup.join("orch.db")).unwrap();
    conn.execute_batch("UPDATE identities SET name='changed' WHERE id='svc'")
        .unwrap();
    conn.close().unwrap();
    let refusal = with_backup(
        &fixture,
        |_| {},
        |pre, backup| {
            confirm(
                &fixture.data,
                pre,
                backup,
                &mut |_| panic!("a list was shown"),
                Consent::Flag,
            )
            .unwrap_err()
        },
    );
    assert!(
        refusal.to_string().contains("differs from the manifest"),
        "{refusal}"
    );
}

#[tokio::test]
async fn text_from_a_backup_cannot_drive_the_terminal() {
    let mut fixture = Fixture::new().await;
    fixture.tamper(
        "UPDATE identities SET name='a'||char(27)||'[2J'||char(10)||'b' WHERE id='local_owner'",
    );
    fixture.write_manifest("full");
    let (_, plan) = agreed(&fixture);
    assert_eq!(plan.identities[0].name, "a\\u{1b}[2J\\nb");
}

#[tokio::test]
async fn an_overlong_preview_is_streamed_with_full_ids_and_no_refusal() {
    let mut fixture = with_identities().await;
    fixture.tamper(
        "UPDATE identities SET name=hex(zeroblob(1024))||char(27) WHERE id='local_owner';
         UPDATE identities SET name=hex(zeroblob(2048)) WHERE id='off';
         UPDATE identity_tokens SET label=hex(zeroblob(2048)) WHERE id='tkn_revoked';
         UPDATE identity_tokens SET id=hex(zeroblob(1024))||'tail',
             label='a'||char(27)||hex(zeroblob(1024)) WHERE id='tkn_kept';
         WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10001)
         INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
         SELECT 't'||i,'local_owner','h'||i,0 FROM n",
    );
    fixture.write_manifest("full");
    let before = everything(&fixture);
    with_backup(
        &fixture,
        |_| {},
        |pre, backup| {
            let mut identities = 0;
            let mut tokens = 0;
            let mut long_id_seen = false;
            confirm(
                &fixture.data,
                pre,
                backup,
                &mut |event| {
                    match event {
                        Preview::Identity(row) => {
                            identities += 1;
                            assert_ne!(row.id, "off");
                            if row.id == "local_owner" {
                                assert!(row.name.ends_with(" [shortened]"));
                                assert!(!row.name.contains('\u{1b}'));
                            }
                        }
                        Preview::Token(row) => {
                            tokens += 1;
                            assert_ne!(row.id, "tkn_revoked");
                            assert_ne!(row.id, "tkn_of_off");
                            if row.id.ends_with("tail") {
                                assert_eq!(row.id, "0".repeat(2048) + "tail");
                                let label = row.label.unwrap();
                                assert!(label.starts_with("a\\u{1b}"));
                                assert!(label.ends_with(" [shortened]"));
                                long_id_seen = true;
                            }
                        }
                        _ => {}
                    }
                    Ok(())
                },
                Consent::Flag,
            )
            .unwrap();
            assert_eq!(identities, 3);
            assert_eq!(tokens, 10_003);
            assert!(long_id_seen);
        },
    );
    assert_eq!(everything(&fixture), before);
}
