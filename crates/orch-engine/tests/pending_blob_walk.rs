//! The walk over the pending `blob.delete` intents (R28), over real SQLite
//! storage. Every data directory, row and object here is made by the test.

use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    store::{
        self, Caller, Entity, EntityKind, Lane, Principal, Storage, StorageExt,
        intents::IntentPayload,
    },
    test_support::{assert_hermetic, make_task},
};
use orch_engine::maintenance::pending_blobs::{
    PendingBlobPages, PendingPage, PendingWalk, after_sweep, at_startup,
};
use orch_infra::{
    blob::{BlobHash, DiskBlobStore},
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        ConnectionHandle, ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions,
        Synchronous, open_connection, test_support,
    },
};
use tokio_util::sync::CancellationToken;

const PROJECT: &str = "served";
const NOW: i64 = 1_800_000_000_000;
const WEEK: i64 = 7 * 86_400_000;
const UNREADABLE: &str = "not a payload";

/// The fields of every warning, by name.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<BTreeMap<&'static str, String>>>>);

impl Warnings {
    fn taken(&self) -> Vec<BTreeMap<&'static str, String>> {
        std::mem::take(&mut *self.0.lock().expect("read the warnings"))
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() == tracing::Level::WARN
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(BTreeMap<&'static str, String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.insert(field.name(), format!("{value:?}"));
            }
        }
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        self.0.lock().expect("record a warning").push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// The one warning of a walk that left something: its counts, and whether it
/// was cut off.
fn assert_summary(warnings: &Warnings, done: &PendingWalk) -> BTreeMap<&'static str, String> {
    let mut taken = warnings.taken();
    assert_eq!(taken.len(), 1, "one warning per walk: {taken:?}");
    let warning = taken.remove(0);
    for (name, value) in [
        ("project", PROJECT.to_string()),
        ("pages", done.pages.to_string()),
        ("scanned", done.scanned.to_string()),
        ("settled", done.settled.to_string()),
        ("deferred", done.deferred.to_string()),
        ("refused", done.refused.to_string()),
        ("unconfirmed", done.unconfirmed.to_string()),
        ("incomplete", done.incomplete.to_string()),
    ] {
        assert_eq!(warning.get(name), Some(&value), "{name}: {warning:?}");
    }
    warning
}

fn owner() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct Fixed;

impl Clock for Fixed {
    fn now_ms(&self) -> i64 {
        NOW
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(NOW)
    }
}

/// The binding of the walk to real storage. The production one belongs to the
/// daemon's assembly.
struct Real<'a>(&'a SqliteStorage);

#[async_trait]
impl PendingBlobPages for Real<'_> {
    async fn highest_pending(&self, caller: Caller) -> store::Result<Option<u64>> {
        self.0.highest_pending_intent(caller).await
    }

    async fn replay_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
    ) -> store::Result<PendingPage> {
        let page = loop {
            let page = self
                .0
                .replay_pending_blob_page(caller.clone(), after, through, now_ms)
                .await?;
            if !page.checking {
                break page;
            }
            tokio::task::yield_now().await;
        };
        Ok(PendingPage {
            checking: page.checking,
            incomplete: page.incomplete,
            scanned: page.scanned,
            settled: page.settled,
            deferred: page.deferred,
            refused: page.refused,
            unconfirmed: page.unconfirmed,
            next: page.next,
        })
    }
}

#[derive(Clone, Copy)]
enum Row {
    /// A deletion of an object that nothing names.
    Delete,
    Other,
}

struct Rig {
    storage: SqliteStorage,
    data: Arc<DataDir>,
    added: AtomicUsize,
    // Last: the storage goes before its directory.
    root: tempfile::TempDir,
}

impl Rig {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("create a temporary folder");
        assert_hermetic(root.path());
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("lock the invented data directory"),
        );
        let (storage, _) = test_support::open(data.clone(), StorageOptions::default())
            .expect("open invented storage");
        Self {
            storage,
            data,
            added: AtomicUsize::new(0),
            root,
        }
    }

    fn pages(&self) -> Real<'_> {
        Real(&self.storage)
    }

    fn raw(&self) -> ConnectionHandle<'_> {
        open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open a fixture connection")
    }

    fn object(&self, hash: &BlobHash) -> PathBuf {
        let name = hash.to_string();
        self.root
            .path()
            .join("data/blobs/sha256")
            .join(&name[..2])
            .join(&name[2..4])
            .join(name)
    }

    fn publish(&self, bytes: &[u8]) -> BlobHash {
        DiskBlobStore::open(self.data.root())
            .expect("open the invented object tree")
            .put(bytes)
            .expect("publish an invented object")
    }

    async fn add(&self, lane: Lane, payloads: Vec<IntentPayload>) -> Vec<u64> {
        self.storage
            .transaction(owner(), lane, move |unit| {
                payloads
                    .iter()
                    .map(|payload| Ok(unit.add_intent(payload, NOW)?.id))
                    .collect()
            })
            .await
            .expect("add invented intents")
    }

    fn workspace(&self) -> IntentPayload {
        let number = self.added.fetch_add(1, Ordering::SeqCst);
        IntentPayload::WorkspaceRemove {
            task: format!("synthetic-{number}"),
        }
    }

    fn deletion(hash: &BlobHash) -> IntentPayload {
        IntentPayload::BlobDelete {
            hash: hash.to_string(),
        }
    }

    /// Rows in order. Each deletion has its own object, returned with its ID.
    async fn rows(&self, rows: &[Row]) -> Vec<(u64, BlobHash)> {
        let mut hashes = Vec::new();
        let payloads = rows
            .iter()
            .enumerate()
            .map(|(index, row)| match row {
                Row::Delete => {
                    let hash = self.publish(format!("object {index}").as_bytes());
                    let payload = Self::deletion(&hash);
                    hashes.push((index, hash));
                    payload
                }
                Row::Other => self.workspace(),
            })
            .collect();
        let ids = self.add(Lane::Entities, payloads).await;
        hashes
            .into_iter()
            .map(|(index, hash)| (ids[index], hash))
            .collect()
    }

    /// A deletion that the performer refuses: its object's bytes are wrong.
    async fn refused_first(&self) -> (u64, BlobHash) {
        let hash = self.publish(b"first object");
        let id = self.add(Lane::Entities, vec![Self::deletion(&hash)]).await[0];
        fs::write(self.object(&hash), b"damaged").expect("damage the invented object");
        (id, hash)
    }

    async fn pending(&self) -> Vec<u64> {
        let view = self.storage.read(owner()).await.expect("open a snapshot");
        view.read_pending_intents(0, 1_000)
            .await
            .expect("read the pending intents")
            .into_iter()
            .map(|intent| intent.id)
            .collect()
    }

    /// One row as stored, without decoding it.
    fn stored(&self, id: u64) -> (String, Option<i64>) {
        self.raw()
            .query_row(
                "SELECT payload, done_at FROM intents WHERE project_id=?1 AND id=?2",
                (PROJECT, id as i64),
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read one stored row")
    }

    fn set_payload(&self, id: u64, payload: &str) {
        let changed = self
            .raw()
            .execute(
                "UPDATE intents SET payload=?1 WHERE project_id=?2 AND id=?3",
                (payload, PROJECT, id as i64),
            )
            .expect("rewrite one invented row");
        assert_eq!(changed, 1);
    }

    async fn close(&self) {
        self.storage.close().await.expect("close invented storage");
    }
}

/// A start runs the walk beside its other work, so its future must be sendable.
fn sendable<T: Send>(future: T) -> T {
    future
}

async fn walk(pages: &dyn PendingBlobPages) -> PendingWalk {
    sendable(at_startup(
        pages,
        &Fixed,
        owner(),
        &CancellationToken::new(),
    ))
    .await
}

/// What the test does around one page, numbered from 1.
#[async_trait]
trait Around: Send + Sync {
    async fn before(&self, _page: usize) {}
    async fn after(&self, _page: usize) {}
}

/// The real storage with something done around its pages.
struct Watched<'a, A> {
    pages: Real<'a>,
    around: A,
    asked: Mutex<Vec<u64>>,
}

impl<'a, A> Watched<'a, A> {
    fn new(rig: &'a Rig, around: A) -> Self {
        Self {
            pages: rig.pages(),
            around,
            asked: Mutex::default(),
        }
    }

    /// The cursor of every page that was asked for.
    fn cursors(&self) -> Vec<u64> {
        self.asked.lock().expect("read the cursors").clone()
    }
}

#[async_trait]
impl<A: Around> PendingBlobPages for Watched<'_, A> {
    async fn highest_pending(&self, caller: Caller) -> store::Result<Option<u64>> {
        self.pages.highest_pending(caller).await
    }

    async fn replay_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
    ) -> store::Result<PendingPage> {
        let number = {
            let mut asked = self.asked.lock().expect("record the cursor");
            asked.push(after);
            asked.len()
        };
        self.around.before(number).await;
        let page = self.pages.replay_page(caller, after, through, now_ms).await;
        self.around.after(number).await;
        page
    }
}

#[tokio::test]
async fn row_65_behind_an_unchanged_prefix_is_settled_in_the_first_start() {
    let rig = Rig::new();
    let (bad, _) = rig.refused_first().await;
    rig.rows(&[Row::Other; 63]).await;
    let (late_id, late) = rig.rows(&[Row::Delete]).await.remove(0);
    assert_eq!((bad, late_id), (1, 65));

    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    let done = walk(&rig.pages()).await;
    assert_eq!(
        done,
        PendingWalk {
            pages: 5,
            scanned: 65,
            settled: 1,
            refused: 1,
            ..Default::default()
        }
    );
    // A completed walk with a refusal: its counts, and no read error.
    let warning = assert_summary(&warnings, &done);
    assert_eq!(warning.get("error"), None, "{warning:?}");
    assert_eq!(rig.pending().await, (1..=64).collect::<Vec<_>>());
    assert!(!rig.object(&late).exists());
    rig.close().await;
}

/// A write of another lane after every page. Its row is above the sample.
struct OtherLane<'a> {
    rig: &'a Rig,
    committed: Mutex<Vec<u64>>,
}

#[async_trait]
impl Around for &OtherLane<'_> {
    async fn after(&self, _page: usize) {
        let ids = self.rig.add(Lane::Claims, vec![self.rig.workspace()]).await;
        self.committed.lock().expect("record the write").extend(ids);
    }
}

#[tokio::test]
async fn several_hundred_mixed_rows_let_another_lane_in_between_pages() {
    let rig = Rig::new();
    let (bad, _) = rig.refused_first().await;
    let rows: Vec<Row> = (0..324)
        .map(|index| {
            if index % 9 == 0 {
                Row::Delete
            } else {
                Row::Other
            }
        })
        .collect();
    let deletions = rig.rows(&rows).await;
    assert_eq!(deletions.len(), 36);

    let other = OtherLane {
        rig: &rig,
        committed: Mutex::default(),
    };
    let watched = Watched::new(&rig, &other);
    let done = walk(&watched).await;

    assert_eq!(
        done,
        PendingWalk {
            pages: 325_usize.div_ceil(16),
            scanned: 325,
            settled: 36,
            refused: 1,
            ..Default::default()
        }
    );
    assert_eq!(
        watched.cursors(),
        (0..21).map(|page| page * 16).collect::<Vec<u64>>()
    );
    let added = other.committed.lock().expect("read the writes").clone();
    assert_eq!(added, (326..=346).collect::<Vec<u64>>());
    let pending = rig.pending().await;
    assert!(pending.contains(&bad));
    assert!(added.iter().all(|id| pending.contains(id)));
    assert!(
        deletions
            .iter()
            .all(|(id, hash)| { !pending.contains(id) && !rig.object(hash).exists() })
    );
    rig.close().await;
}

/// Asks for the stop while the given page is in progress.
struct StopDuring {
    page: usize,
    stop: CancellationToken,
}

#[async_trait]
impl Around for StopDuring {
    async fn before(&self, page: usize) {
        if page == self.page {
            self.stop.cancel();
        }
    }
}

#[tokio::test]
async fn a_stop_lets_the_page_end_and_starts_nothing_new() {
    let rig = Rig::new();
    let mut rows = [Row::Other; 48];
    for index in [0, 16, 32] {
        rows[index] = Row::Delete;
    }
    let deletions = rig.rows(&rows).await;
    let stop = CancellationToken::new();
    let watched = Watched::new(
        &rig,
        StopDuring {
            page: 2,
            stop: stop.clone(),
        },
    );

    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    let done = at_startup(&watched, &Fixed, owner(), &stop).await;
    assert_eq!(
        done,
        PendingWalk {
            pages: 2,
            scanned: 32,
            settled: 2,
            incomplete: true,
            ..Default::default()
        }
    );
    let warning = assert_summary(&warnings, &done);
    assert_eq!(warning.get("error"), None, "{warning:?}");
    assert_eq!(watched.cursors(), [0, 16]);
    let (left_id, left) = &deletions[2];
    assert!(rig.pending().await.contains(left_id));
    assert!(rig.object(left).exists());

    // The next walk begins at 0 again and reaches what was left.
    let next = walk(&rig.pages()).await;
    assert_eq!(
        (next.scanned, next.settled, next.incomplete),
        (46, 1, false)
    );
    assert!(!rig.object(left).exists());
    rig.close().await;
}

#[tokio::test]
async fn a_walk_that_is_already_stopped_reads_nothing() {
    let rig = Rig::new();
    let deletions = rig.rows(&[Row::Delete]).await;
    let stop = CancellationToken::new();
    stop.cancel();

    assert_eq!(
        at_startup(&rig.pages(), &Fixed, owner(), &stop).await,
        PendingWalk {
            incomplete: true,
            ..Default::default()
        }
    );
    assert!(rig.object(&deletions[0].1).exists());
    rig.close().await;
}

#[tokio::test]
async fn a_project_with_nothing_pending_reads_no_page() {
    let rig = Rig::new();
    assert_eq!(walk(&rig.pages()).await, PendingWalk::default());
    rig.close().await;
}

/// Adds one deletion while the first page is in progress.
struct Arrives<'a> {
    rig: &'a Rig,
    hash: BlobHash,
}

#[async_trait]
impl Around for Arrives<'_> {
    async fn before(&self, page: usize) {
        if page == 1 {
            self.rig
                .add(Lane::Entities, vec![Rig::deletion(&self.hash)])
                .await;
        }
    }
}

#[tokio::test]
async fn a_row_added_after_the_sample_waits_for_the_next_walk() {
    let rig = Rig::new();
    rig.rows(&[Row::Delete]).await;
    let hash = rig.publish(b"arrives later");
    let watched = Watched::new(&rig, Arrives { rig: &rig, hash });

    let done = walk(&watched).await;
    assert_eq!((done.scanned, done.settled, done.incomplete), (1, 1, false));
    assert_eq!(rig.pending().await, [2]);
    assert!(rig.object(&hash).exists());

    assert_eq!(walk(&rig.pages()).await.settled, 1);
    assert!(rig.pending().await.is_empty());
    assert!(!rig.object(&hash).exists());
    rig.close().await;
}

#[tokio::test]
async fn a_walk_after_a_sweep_takes_its_rows_and_the_ones_left_before() {
    let rig = Rig::new();
    let (left, left_hash) = rig.refused_first().await;
    assert_eq!(walk(&rig.pages()).await.refused, 1);
    assert_eq!(rig.pending().await, [left]);

    // The object is whole again, and the sweep retires another one.
    fs::write(rig.object(&left_hash), b"first object").expect("repair the invented object");
    let swept = rig.publish(b"swept");
    rig.raw()
        .execute(
            "INSERT INTO blobs VALUES(?1,?2,5,'disk',0,?3)",
            (PROJECT, swept.to_string(), NOW - WEEK),
        )
        .expect("register an object that nothing names");
    loop {
        let result = rig
            .storage
            .retire_blob_page(owner(), DeletionExclusion::default(), None, NOW)
            .await
            .expect("retire one page");
        if result != orch_infra::sqlite::BlobRetirement::Checking {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(rig.pending().await.len(), 2);

    let done = after_sweep(&rig.pages(), &Fixed, owner(), &CancellationToken::new()).await;
    assert_eq!(
        done,
        PendingWalk {
            pages: 1,
            scanned: 2,
            settled: 2,
            ..Default::default()
        }
    );
    assert!(rig.pending().await.is_empty());
    assert!(!rig.object(&swept).exists());
    assert!(!rig.object(&left_hash).exists());
    rig.close().await;
}

/// Adds one deletion while the first page is in progress and makes its row
/// unreadable.
struct ArrivesUnreadable<'a> {
    rig: &'a Rig,
    hash: BlobHash,
}

#[async_trait]
impl Around for ArrivesUnreadable<'_> {
    async fn before(&self, page: usize) {
        if page == 1 {
            let id = self
                .rig
                .add(Lane::Entities, vec![Rig::deletion(&self.hash)])
                .await[0];
            self.rig.set_payload(id, UNREADABLE);
        }
    }
}

#[tokio::test]
async fn an_unreadable_row_above_the_sample_does_not_cut_the_walk_off() {
    let rig = Rig::new();
    let (early_id, early) = rig.rows(&[Row::Delete]).await.remove(0);
    let late = rig.publish(b"arrives unreadable");
    let watched = Watched::new(
        &rig,
        ArrivesUnreadable {
            rig: &rig,
            hash: late,
        },
    );

    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    assert_eq!(
        walk(&watched).await,
        PendingWalk {
            pages: 1,
            scanned: 1,
            settled: 1,
            ..Default::default()
        }
    );
    assert!(warnings.taken().is_empty());
    assert!(rig.stored(early_id).1.is_some());
    assert!(!rig.object(&early).exists());
    assert_eq!(rig.stored(early_id + 1), (UNREADABLE.to_string(), None));
    assert_eq!(
        fs::read(rig.object(&late)).expect("preserved bytes"),
        b"arrives unreadable"
    );
    rig.close().await;
}

#[tokio::test]
async fn an_unreadable_row_cuts_the_walk_off_at_its_page() {
    assert_unreadable_row_cuts_walk_off(20).await;
}

#[tokio::test]
async fn damage_after_a_full_healthy_page_leaves_later_deletions_pending_until_repair() {
    assert_unreadable_row_cuts_walk_off(17).await;
}

async fn assert_unreadable_row_cuts_walk_off(damaged_id: u64) {
    let rig = Rig::new();
    let mut rows = [Row::Other; 33];
    // One deletion on the good page, the damaged deletion, and healthy
    // deletions on the damaged page and the next one. For damage at row 20,
    // row 17 also proves that the page cannot hand out a decoded prefix.
    for id in [1, 17, damaged_id, 21, 33] {
        rows[id as usize - 1] = Row::Delete;
    }
    let deletions = rig.rows(&rows).await;
    let (original, _) = rig.stored(damaged_id);
    rig.set_payload(damaged_id, UNREADABLE);

    let warnings = Warnings::default();
    let _guard = tracing::subscriber::set_default(warnings.clone());
    let done = walk(&rig.pages()).await;
    assert_eq!(
        done,
        PendingWalk {
            pages: 1,
            scanned: 16,
            settled: 1,
            incomplete: true,
            ..Default::default()
        }
    );
    let warning = assert_summary(&warnings, &done);
    assert_eq!(
        warning.get("error").map(String::as_str),
        Some("pending intent row could not be read"),
        "{warning:?}"
    );
    assert_eq!(warning.get("intent_id"), Some(&damaged_id.to_string()));
    assert!(!format!("{warning:?}").contains(UNREADABLE), "{warning:?}");
    let (first_id, first_hash) = &deletions[0];
    assert!(rig.stored(*first_id).1.is_some());
    assert!(!rig.object(first_hash).exists());
    for (id, hash) in &deletions[1..] {
        assert_eq!(rig.stored(*id).1, None, "row {id}");
        let expected = format!("object {}", id - 1);
        assert_eq!(
            fs::read(rig.object(hash)).expect("read the preserved object"),
            expected.as_bytes(),
            "row {id}"
        );
    }

    let mut task = make_task();
    task.id = "unrelated-task".into();
    rig.storage
        .transaction(owner(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task))).map(|_| ())
        })
        .await
        .expect("commit unrelated normal work while an intent is unreadable");
    let snapshot = rig.storage.read(owner()).await.expect("open a snapshot");
    assert!(
        snapshot
            .get(EntityKind::Task, "unrelated-task")
            .await
            .expect("read the committed task while an intent is unreadable")
            .is_some()
    );
    drop(snapshot);
    assert_eq!(rig.stored(damaged_id), (UNREADABLE.to_string(), None));

    // The repaired row lets the next walk through to the sample.
    rig.set_payload(damaged_id, &original);
    assert_eq!(
        walk(&rig.pages()).await,
        PendingWalk {
            pages: 2,
            scanned: 32,
            settled: deletions.len() - 1,
            ..Default::default()
        }
    );
    assert!(warnings.taken().is_empty());
    for (id, hash) in &deletions {
        assert!(rig.stored(*id).1.is_some(), "row {id}");
        assert!(!rig.object(hash).exists(), "row {id}");
    }
    rig.close().await;
}
