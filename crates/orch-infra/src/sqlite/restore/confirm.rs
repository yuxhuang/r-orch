//! Switched-off T23 restore: R78's part of R138 step 1, the identities and
//! tokens that a restore re-enables and the confirmation of that list. Nothing
//! calls this.
//!
//! [`confirm`] shows the list and takes the answer. [`stage`] reads it all again
//! and stages only what was confirmed. Neither writes anything before that.
//!
//! [`super::facade`] stages through this, since [`super::stage`] does not look at
//! the list. What it judged beside the list it binds into the same [`Plan`] with
//! [`confirm_bound`]; [`Preconditions::confirmed`] stays its word for that.
use super::{Confirmation, Preconditions, Result, SqliteError, Staged, marker};
use crate::{
    data_dir::{
        DataDir,
        backup::restore::{self, Kind},
        confined::{ConfinedDir, ConfinedError, FileAccess},
    },
    sqlite::init::PROJECT_DIRECTORY,
};
use nix::{fcntl::AtFlags, sys::stat};
use rusqlite::{
    Connection, OpenFlags, Row, Statement, Transaction,
    config::DbConfig,
    types::{ToSqlOutput, ValueRef},
};
use sha2::{Digest, Sha256};
use std::{
    fmt::Write as _,
    io::{self, Read as _},
    os::{fd::AsFd, unix::ffi::OsStrExt},
    path::Path,
};

const LABEL_BYTES: usize = 1024;
pub(crate) const UNKNOWN_MARK: &str = "unknown, may have been disabled or revoked";
const UNKNOWN_WARNING: &str =
    "Warning: the replaced database's disabling and revocation history could not be read.";

const IDENTITIES: &str = "SELECT id, kind, name FROM identities WHERE enabled<>0 ORDER BY id";
const TOKENS: &str = "SELECT id, identity_id, label, allows_destructive, expires_at, token_sha256
    FROM identity_tokens t WHERE revoked_at IS NULL
    AND NOT EXISTS(SELECT 1 FROM identities i WHERE i.id=t.identity_id AND i.enabled=0)
    ORDER BY id";
const IDENTITY_OFF: &str = "SELECT EXISTS(SELECT 1 FROM identities
    WHERE id=?1 AND (enabled=0 OR disabled_at IS NOT NULL))";
/// The token by its id or its hash, or the identity the backup gives it.
const TOKEN_OFF: &str = "SELECT EXISTS(
    SELECT 1 FROM identity_tokens t LEFT JOIN identities i ON i.id=t.identity_id
    WHERE (t.id=?1 OR t.token_sha256=?2)
    AND (t.revoked_at IS NOT NULL OR i.enabled=0 OR i.disabled_at IS NOT NULL))
    OR EXISTS(SELECT 1 FROM identities
    WHERE id=?3 AND (enabled=0 OR disabled_at IS NOT NULL))";

/// What could be learnt of the state that the restore replaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplacedState {
    Read,
    /// No database stands there.
    Absent,
    /// Every row has an unknown mark.
    Unreadable,
}

/// The finding for one preview row. An absent database has its own state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryMark {
    Unmarked,
    DisabledOrRevoked,
    Unknown,
}

impl HistoryMark {
    pub(crate) fn text(self) -> Option<&'static str> {
        match self {
            Self::Unmarked => None,
            Self::DisabledOrRevoked => Some("disabled or revoked in the replaced database"),
            Self::Unknown => Some(UNKNOWN_MARK),
        }
    }
}

/// One identity that the backup holds enabled. Its texts are escaped: a backup
/// is input and they are shown at a terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Identity {
    pub id: String,
    pub kind: String,
    pub name: String,
    /// R78: by the replaced state.
    pub mark: HistoryMark,
}

/// One token that the backup holds enabled, escaped as [`Identity`] is. Its
/// hash is not listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Token {
    pub id: String,
    pub identity_id: String,
    pub label: Option<String>,
    pub allows_destructive: bool,
    pub expires_at: Option<i64>,
    /// R78: by the replaced state, the token or its identity.
    pub mark: HistoryMark,
}

/// Emit these events in order. A renderer uses the escaped row fields and
/// prints `Warning` as supplied. Token hashes are never emitted.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Preview {
    State(ReplacedState),
    Warning(&'static str),
    Identity(Identity),
    Token(Token),
}

/// What one confirmation covers. Two plans are equal only for the same backup,
/// the same data directory and the same list.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Plan {
    /// The device and inode of the data directory that is restored into.
    destination: (nix::libc::dev_t, nix::libc::ino_t),
    kind: Kind,
    schema_version: u32,
    /// The manifest's rows, which the backup was verified against.
    files: Vec<(String, u64, String)>,
    replaced: ReplacedState,
    /// The verified manifest binds the rows and their order. Bind the marks
    /// separately to check consent without retaining any displayed rows.
    marks: Option<[u8; 32]>,
    /// [`listed_digest`] of the rows as they were read for the list. SQLite
    /// reads by name, so the manifest alone does not say what was shown.
    listed: [u8; 32],
    /// The digest of what the caller judged beside the list.
    evidence: [u8; 32],
}

/// How the owner can agree (R78).
pub(crate) enum Consent<'a> {
    /// `--yes`.
    Flag,
    /// A terminal: true only when the owner typed the confirmation.
    Typed(&'a mut dyn FnMut() -> io::Result<bool>),
    /// Neither a terminal nor `--yes`.
    Missing,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("the restore was not confirmed")]
    Declined,
    #[error("no terminal to confirm at: --yes is needed")]
    NoTerminal,
    #[error("what the restore would do changed after it was confirmed")]
    Stale,
    #[error("the list could not be shown or the answer read: {0}")]
    Answer(io::Error),
    #[error(transparent)]
    Restore(#[from] SqliteError),
}

impl Refusal {
    /// The exit status where R78 gives one.
    pub(crate) fn exit_code(&self) -> Option<i32> {
        match self {
            Self::NoTerminal => Some(2),
            Self::Declined | Self::Stale | Self::Answer(_) | Self::Restore(_) => None,
        }
    }
}

/// The owner's agreement to one [`Plan`]. Only [`confirm`] makes one, and one
/// staging uses it up.
#[derive(Debug)]
pub(crate) struct Confirmed {
    plan: Plan,
    how: Confirmation,
}

impl Confirmed {
    /// What the marker keeps (D-1.2).
    pub(crate) fn confirmation(&self) -> Confirmation {
        self.how
    }

    /// The [`listed_digest`] of what was agreed to.
    pub(super) fn listed(&self) -> [u8; 32] {
        self.plan.listed
    }
}

/// Read the list, pass it to `show` and only then read the consent, `--yes`
/// too. The caller holds `data` under the restore lock and `backup` is the path
/// of the directory in `pre`. `pre.confirmed` is not read.
pub(crate) fn confirm(
    data: &DataDir,
    pre: &Preconditions<'_>,
    backup: &Path,
    show: &mut dyn FnMut(Preview) -> io::Result<()>,
    consent: Consent<'_>,
) -> std::result::Result<Confirmed, Refusal> {
    confirm_bound(data, pre, backup, show, [0; 32], &mut || Ok(()), consent)
}

/// [`confirm`] for a caller with more to disclose. `after` shows it, after the
/// list and before the one answer, and `evidence` is bound into the plan.
pub(super) fn confirm_bound(
    data: &DataDir,
    pre: &Preconditions<'_>,
    backup: &Path,
    show: &mut dyn FnMut(Preview) -> io::Result<()>,
    evidence: [u8; 32],
    after: &mut dyn FnMut() -> io::Result<()>,
    consent: Consent<'_>,
) -> std::result::Result<Confirmed, Refusal> {
    let plan = read_plan(data, pre, backup, evidence, Some(show))?;
    after().map_err(Refusal::Answer)?;
    let how = match consent {
        Consent::Flag => Confirmation::Yes,
        Consent::Typed(typed) => {
            if !typed().map_err(Refusal::Answer)? {
                return Err(Refusal::Declined);
            }
            Confirmation::Typed
        }
        Consent::Missing => return Err(Refusal::NoTerminal),
    };
    Ok(Confirmed { plan, how })
}

/// [`super::stage`], only while the plan still reads as it was confirmed.
pub(crate) fn stage(
    data: &DataDir,
    pre: &Preconditions<'_>,
    backup: &Path,
    confirmed: Confirmed,
    now_ms: i64,
) -> std::result::Result<Staged, Refusal> {
    held_to(data, pre, backup, &confirmed, [0; 32])?;
    Ok(super::stage(data, pre, now_ms)?)
}

/// The plan still reads as it was confirmed, with `evidence` as it is now.
pub(super) fn held_to(
    data: &DataDir,
    pre: &Preconditions<'_>,
    backup: &Path,
    confirmed: &Confirmed,
    evidence: [u8; 32],
) -> std::result::Result<(), Refusal> {
    if read_plan(data, pre, backup, evidence, None)? != confirmed.plan {
        return Err(Refusal::Stale);
    }
    Ok(())
}

/// Bind the confirmed canonical UTF-8 destination in the caller's staged stamp
/// transaction. Plain restore leaves the recorded directory alone.
pub(super) fn bind_archive_destination(
    tx: &Transaction<'_>,
    destination: Option<&str>,
) -> Result<()> {
    let Some(destination) = destination else {
        return Ok(());
    };
    let written = tx.execute(
        "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value, revision=revision+1",
        (PROJECT_DIRECTORY, destination),
    )?;
    if written != 1 {
        return Err(super::refused(
            "the staged database did not record the project directory",
        ));
    }
    Ok(())
}

/// Compare the binding on the caller's read-only reopen between the two staged
/// hashes. A missing or different value refuses archive import.
pub(super) fn check_archive_destination(
    conn: &Connection,
    destination: Option<&str>,
) -> Result<()> {
    let Some(destination) = destination else {
        return Ok(());
    };
    let matches: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1 AND value=?2 COLLATE BINARY)",
        (PROJECT_DIRECTORY, destination),
        |row| row.get(0),
    )?;
    if !matches {
        return Err(super::refused(
            "the staged database does not hold the confirmed project directory",
        ));
    }
    Ok(())
}

type PreviewSink<'a> = &'a mut dyn FnMut(Preview) -> io::Result<()>;

fn read_plan(
    data: &DataDir,
    pre: &Preconditions<'_>,
    backup: &Path,
    evidence: [u8; 32],
    show: Option<PreviewSink<'_>>,
) -> std::result::Result<Plan, Refusal> {
    let root = data.root();
    // R138: no database is opened at its live name while a marker stands.
    if root
        .list()
        .map_err(SqliteError::from)?
        .iter()
        .any(|name| name == marker::NAME)
    {
        return Err(refused("a marker of an unfinished restore stands").into());
    }
    restore::verify(pre.backup, pre.kind, pre.schema_version, pre.files)
        .map_err(|e| refused(e.to_string()))?;
    // SQLite opens by name, so the name has to be the directory just verified.
    let path = std::fs::canonicalize(backup).map_err(SqliteError::from)?;
    if identity(&ConfinedDir::open(&path).map_err(SqliteError::from)?)? != identity(pre.backup)? {
        return Err(refused("the path is not the backup that was verified").into());
    }
    let backup = open_alone(&path.join("orch.db")).map_err(SqliteError::from)?;
    let mut rows = PreviewRows {
        identities: backup.prepare(IDENTITIES).map_err(SqliteError::from)?,
        tokens: backup.prepare(TOKENS).map_err(SqliteError::from)?,
    };
    let (mut replaced, live) = open_replaced(data)?;
    let mut history = live.as_ref().and_then(|conn| History::prepare(conn).ok());
    let marks = history
        .as_mut()
        .and_then(|history| rows.digest(history).ok());
    if replaced == ReplacedState::Read && marks.is_none() {
        replaced = ReplacedState::Unreadable;
        history = None;
    }
    let listed = if let Some(show) = show {
        show(Preview::State(replaced)).map_err(Refusal::Answer)?;
        if replaced == ReplacedState::Unreadable {
            show(Preview::Warning(UNKNOWN_WARNING)).map_err(Refusal::Answer)?;
        }
        let listed = rows.show(replaced, history.as_mut(), show)?;
        if replaced == ReplacedState::Unreadable {
            show(Preview::Warning(UNKNOWN_WARNING)).map_err(Refusal::Answer)?;
        }
        listed
    } else {
        listed_digest(&backup)?
    };
    Ok(Plan {
        destination: identity(root)?,
        kind: pre.kind,
        schema_version: pre.schema_version,
        files: pre
            .files
            .iter()
            .map(|file| (file.name.to_owned(), file.size, file.sha256.to_owned()))
            .collect(),
        replaced,
        marks,
        listed,
        evidence,
    })
}

/// The columns of [`IDENTITIES`] and [`TOKENS`].
const IDENTITY_COLUMNS: usize = 3;
const TOKEN_COLUMNS: usize = 6;

/// Every value of one listed row, the token's hash included, each under its type
/// and length.
fn note_row(digest: &mut Sha256, row: &Row<'_>, columns: usize) -> rusqlite::Result<()> {
    digest.update((columns as u64).to_le_bytes());
    for column in 0..columns {
        let (kind, number);
        let bytes: &[u8] = match row.get_ref(column)? {
            ValueRef::Null => {
                kind = 0_u8;
                &[]
            }
            ValueRef::Integer(value) => {
                kind = 1;
                number = value.to_le_bytes();
                &number
            }
            ValueRef::Real(value) => {
                kind = 2;
                number = value.to_le_bytes();
                &number
            }
            ValueRef::Text(value) => {
                kind = 3;
                value
            }
            ValueRef::Blob(value) => {
                kind = 4;
                value
            }
        };
        digest.update([kind]);
        digest.update((bytes.len() as u64).to_le_bytes());
        digest.update(bytes);
    }
    Ok(())
}

/// The digest of the identities and tokens that `conn` would list.
pub(super) fn listed_digest(conn: &Connection) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    for (sql, columns) in [(IDENTITIES, IDENTITY_COLUMNS), (TOKENS, TOKEN_COLUMNS)] {
        let mut statement = conn.prepare(sql)?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            note_row(&mut digest, row, columns)?;
        }
    }
    Ok(digest.finalize().into())
}

struct PreviewRows<'a> {
    identities: Statement<'a>,
    tokens: Statement<'a>,
}

impl PreviewRows<'_> {
    // Check all history queries before printing any row so a failed history
    // read cannot leave the first part of the list looking unmarked.
    fn digest(&mut self, history: &mut History<'_>) -> rusqlite::Result<[u8; 32]> {
        let mut digest = Sha256::new();
        let mut identities = self.identities.query([])?;
        while let Some(row) = identities.next()? {
            digest.update([u8::from(history.identity_off(row)?)]);
        }
        let mut tokens = self.tokens.query([])?;
        while let Some(row) = tokens.next()? {
            digest.update([u8::from(history.token_off(row)?)]);
        }
        Ok(digest.finalize().into())
    }

    /// Show every row and return the [`listed_digest`] of the rows shown.
    fn show(
        &mut self,
        replaced: ReplacedState,
        mut history: Option<&mut History<'_>>,
        show: PreviewSink<'_>,
    ) -> std::result::Result<[u8; 32], Refusal> {
        let mut digest = Sha256::new();
        let mut identities = self.identities.query([]).map_err(SqliteError::from)?;
        while let Some(row) = identities.next().map_err(SqliteError::from)? {
            note_row(&mut digest, row, IDENTITY_COLUMNS).map_err(SqliteError::from)?;
            let off = history.as_mut().map(|h| h.identity_off(row));
            let entry = Identity {
                id: escaped(bytes(row, 0)?),
                kind: display_label(bytes(row, 1)?),
                name: display_label(bytes(row, 2)?),
                mark: mark(replaced, off)?,
            };
            show(Preview::Identity(entry)).map_err(Refusal::Answer)?;
        }
        let mut tokens = self.tokens.query([]).map_err(SqliteError::from)?;
        while let Some(row) = tokens.next().map_err(SqliteError::from)? {
            note_row(&mut digest, row, TOKEN_COLUMNS).map_err(SqliteError::from)?;
            let off = history.as_mut().map(|h| h.token_off(row));
            let entry = Token {
                id: escaped(bytes(row, 0)?),
                identity_id: escaped(bytes(row, 1)?),
                label: match row.get_ref(2).map_err(SqliteError::from)? {
                    ValueRef::Null => None,
                    _ => Some(display_label(bytes(row, 2)?)),
                },
                allows_destructive: row.get::<_, i64>(3).map_err(SqliteError::from)? != 0,
                expires_at: row.get(4).map_err(SqliteError::from)?,
                mark: mark(replaced, off)?,
            };
            show(Preview::Token(entry)).map_err(Refusal::Answer)?;
        }
        Ok(digest.finalize().into())
    }
}

struct History<'a> {
    identities: Statement<'a>,
    tokens: Statement<'a>,
}

impl<'a> History<'a> {
    fn prepare(conn: &'a Connection) -> rusqlite::Result<Self> {
        Ok(Self {
            identities: conn.prepare(IDENTITY_OFF)?,
            tokens: conn.prepare(TOKEN_OFF)?,
        })
    }

    fn identity_off(&mut self, row: &Row<'_>) -> rusqlite::Result<bool> {
        self.identities
            .query_row([text_param(row, 0)?], |r| r.get(0))
    }

    fn token_off(&mut self, row: &Row<'_>) -> rusqlite::Result<bool> {
        self.tokens.query_row(
            [
                text_param(row, 0)?,
                text_param(row, 5)?,
                text_param(row, 1)?,
            ],
            |r| r.get(0),
        )
    }
}

fn text_param<'a>(row: &'a Row<'_>, column: usize) -> rusqlite::Result<ToSqlOutput<'a>> {
    Ok(ToSqlOutput::Borrowed(row.get_ref(column)?))
}

fn bytes<'a>(row: &'a Row<'_>, column: usize) -> Result<&'a [u8]> {
    match row.get_ref(column)? {
        ValueRef::Text(bytes) => Ok(bytes),
        value => {
            Err(rusqlite::Error::InvalidColumnType(column, String::new(), value.data_type()).into())
        }
    }
}

fn mark(replaced: ReplacedState, off: Option<rusqlite::Result<bool>>) -> Result<HistoryMark> {
    let off = off.transpose()?;
    Ok(match (replaced, off) {
        (ReplacedState::Read, Some(true)) => HistoryMark::DisabledOrRevoked,
        (ReplacedState::Unreadable, _) => HistoryMark::Unknown,
        _ => HistoryMark::Unmarked,
    })
}

pub(super) fn open_replaced(data: &DataDir) -> Result<(ReplacedState, Option<Connection>)> {
    let root = data.root();
    // A link or another type under one of these names refuses the restore.
    for name in ["orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        match root.check_file(name, FileAccess::Read) {
            Ok(()) => {}
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    match root.check_file("orch.db", FileAccess::Read) {
        Ok(()) => {}
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
            return Ok((ReplacedState::Absent, None));
        }
        Err(error) => return Err(error.into()),
    }
    // A pending rollback must be recovered before the base can be trusted.
    // An empty database can make SQLite unlink a WAL while opening it.
    let database_size = member_size(root, "orch.db")?;
    if rollback_pending(root)? || database_size == 0 {
        return Ok((ReplacedState::Unreadable, None));
    }
    let database = data.database_path();
    let connection = if member_size(root, "orch.db-wal")? > 0 {
        // The Unix VFS attempts fchown on a WAL when running as root, even
        // for a read. Keep recovery available without opening that WAL.
        if nix::unistd::geteuid().is_root() {
            return Ok((ReplacedState::Unreadable, None));
        }
        // SQLite casts the on-disk page count to u32. Exclude sizes that
        // could wrap to zero and cause it to delete the live WAL.
        if database_size > i64::from(u32::MAX) * 512 {
            return Ok((ReplacedState::Unreadable, None));
        }
        open_wal(&database)
    } else {
        open_alone(&database)
    };
    Ok(match connection {
        Ok(conn) => (ReplacedState::Read, Some(conn)),
        Err(_) => (ReplacedState::Unreadable, None),
    })
}

fn open_wal(database: &Path) -> rusqlite::Result<Connection> {
    // R138's stopped-daemon lock already excludes writers. Exclusive pager
    // mode selected before its first read uses a heap WAL index, so SQLite
    // never opens the live -shm. Do not checkpoint when the connection closes.
    // unix-none omits process-wide file locks and has no shared-memory map.
    // SQLite's nolock URI option would disable WAL support in the pager.
    let conn = open_uri(database, "vfs=unix-none")?;
    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)?;
    let mode = conn.pragma_update_and_check(None, "locking_mode", "EXCLUSIVE", |row| {
        row.get::<_, String>(0)
    })?;
    if mode != "exclusive" {
        return Err(rusqlite::Error::InvalidQuery);
    }
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.execute_batch("BEGIN")?;
    Ok(conn)
}

/// Whether the rollback journal awaits recovery, by the first byte as SQLite's
/// `hasHotJournal` judges it. A zero there is a cold journal, committed or not
/// yet synced, and the database reads without it. A journal whose first byte
/// cannot be read counts as pending.
fn rollback_pending(dir: &ConfinedDir) -> Result<bool> {
    const NAME: &str = "orch.db-journal";
    if member_size(dir, NAME)? == 0 {
        return Ok(false);
    }
    let mut first = [0];
    let read = dir
        .open_file(NAME, FileAccess::Read)
        .is_ok_and(|mut journal| journal.read_exact(&mut first).is_ok());
    Ok(!read || first != [0])
}

fn member_size(dir: &ConfinedDir, name: &str) -> Result<i64> {
    match stat::fstatat(dir.as_fd(), name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(found) => Ok(found.st_size),
        Err(nix::errno::Errno::ENOENT) => Ok(0),
        Err(error) => Err(io::Error::from(error).into()),
    }
}

/// Read `database` as a file that nothing changes: SQLite takes no lock and
/// makes no log or shared memory beside it, whatever its journal mode.
pub(super) fn open_alone(database: &Path) -> rusqlite::Result<Connection> {
    let conn = open_uri(database, "immutable=1")?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    Ok(conn)
}

fn open_uri(database: &Path, options: &str) -> rusqlite::Result<Connection> {
    let mut uri = String::from("file:");
    for &byte in database.as_os_str().as_bytes() {
        if byte.is_ascii_alphanumeric() || b"/-_.".contains(&byte) {
            uri.push(char::from(byte));
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(uri, "%{byte:02X}");
        }
    }
    uri.push('?');
    uri.push_str(options);
    Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
}

fn identity(dir: &ConfinedDir) -> Result<(nix::libc::dev_t, nix::libc::ino_t)> {
    let found = stat::fstat(dir.as_fd()).map_err(io::Error::from)?;
    Ok((found.st_dev, found.st_ino))
}

/// Escape terminal controls and any malformed UTF-8 without losing ID bytes.
fn escaped(bytes: &[u8]) -> String {
    let mut text = String::new();
    for chunk in bytes.utf8_chunks() {
        text.extend(chunk.valid().escape_debug());
        for byte in chunk.invalid() {
            let _ = write!(text, "\\x{byte:02x}");
        }
    }
    text
}

fn display_label(bytes: &[u8]) -> String {
    if let Some(prefix) = bytes.get(..LABEL_BYTES)
        && bytes.len() > LABEL_BYTES
    {
        format!("{} [shortened]", escaped(prefix))
    } else {
        escaped(bytes)
    }
}

fn refused(reason: impl std::fmt::Display) -> SqliteError {
    io::Error::other(format!("restore confirmation refused: {reason}")).into()
}
