//! Physical R97 proofs above one object: 64 MiB, the split, repeats and order.
use super::*;
use crate::blob::MAX_BLOB_BYTES;

const MAX: usize = MAX_BLOB_BYTES as usize;

pub(super) fn manifest(rig: &Rig, task: &str) -> serde_json::Value {
    let mut header =
        serde_json::from_str::<serde_json::Value>(&rig.stored("p", task)).unwrap()["refs"].clone();
    let chunks: Vec<_> = rig.conn.prepare("SELECT sha256,size FROM retry_blob_refs WHERE project_id='p' AND task_id=?1 ORDER BY ordinal").unwrap()
        .query_map([task], |r| Ok(serde_json::json!({"sha256": r.get::<_,String>(0)?, "size": r.get::<_,i64>(1)?}))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
    header["chunks"] = chunks.into();
    header
}

pub(super) fn edit_chunks(rig: &Rig, task: &str, change: impl FnOnce(&mut Vec<serde_json::Value>)) {
    let mut value = manifest(rig, task);
    change(value["chunks"].as_array_mut().unwrap());
    rig.conn
        .execute(
            "DELETE FROM retry_blob_refs WHERE project_id='p' AND task_id=?1",
            [task],
        )
        .unwrap();
    for (ordinal, chunk) in value["chunks"].as_array().unwrap().iter().enumerate() {
        rig.conn
            .execute(
                "INSERT INTO retry_blob_refs VALUES('p',?1,?2,?3,?4)",
                params![
                    task,
                    ordinal as i64,
                    chunk["sha256"].as_str().unwrap(),
                    chunk["size"].as_i64().unwrap()
                ],
            )
            .unwrap();
    }
}

#[test]
fn text_of_exactly_64_mib_is_one_object_named_by_the_whole_hash() {
    let mut rig = rig();
    let text = text_of(MAX);
    rig.put("p", &retry("one", 1, 1, &text));
    let hash = BlobHash::of(text.as_bytes()).to_string();
    assert_eq!(rig.objects(), std::slice::from_ref(&hash));
    let doc = manifest(&rig, "one");
    assert_eq!(doc["sha256"], hash.as_str());
    assert_eq!(doc["chunks"].as_array().unwrap().len(), 1);
    assert_eq!(rig.registrations("p"), [(hash, MAX as i64)]);
    assert!(rig.reader("p").read_retry("one").unwrap().unwrap().error == text);
}

#[test]
fn a_split_value_names_no_object_and_a_failure_on_a_later_chunk_names_nothing() {
    let mut rig = rig();
    // The euro sign is three bytes and starts one byte before the boundary.
    let text = format!("{}€", text_of(MAX - 1));
    assert_eq!(text.len(), MAX + 2);
    let who = caller("p");
    let faulty = Faulty {
        inner: &rig.blobs,
        puts_allowed: Cell::new(1),
        corrupt_reads: false,
        unreadable: false,
    };
    let tx = rig.conn.transaction().unwrap();
    let result = Retries::with_objects(&tx, &who, &faulty).put_retry(&retry("t", 1, 1, &text), 0);
    assert!(matches!(result, Err(SqliteError::Io(_))), "{result:?}");
    tx.commit().unwrap();
    assert!(rig.reader("p").read_retry("t").unwrap().is_none());
    assert!(rig.registrations("p").is_empty());
    // The first object reached the disk and nothing names it.
    assert_eq!(rig.objects().len(), 1);

    // A retry reuses it and completes.
    rig.put("p", &retry("t", 1, 1, &text));
    let doc = manifest(&rig, "t");
    assert_eq!(doc["bytes"], MAX as u64 + 2);
    assert_eq!(doc["chunks"][0]["size"], MAX as u64);
    assert_eq!(doc["chunks"][1]["size"], 2);
    let whole = BlobHash::of(text.as_bytes()).to_string();
    assert_eq!(doc["sha256"], whole.as_str());
    assert!(!rig.object_path(&whole).exists());
    assert_eq!(rig.objects().len(), 2);
    assert_eq!(rig.registrations("p").len(), 2);
    // No object is valid UTF-8 by itself: only the joined bytes decode.
    let first =
        std::fs::read(rig.object_path(doc["chunks"][0]["sha256"].as_str().unwrap())).unwrap();
    assert!(std::str::from_utf8(&first).is_err());
    assert!(rig.reader("p").read_retry("t").unwrap().unwrap().error == text);
}

#[test]
fn repeated_chunks_keep_every_position_and_a_reorder_or_a_lost_one_is_refused() {
    let mut rig = rig();
    let a = text_of(MAX);
    let text = format!("{a}{a}z");
    rig.put("p", &retry("t", 1, 1, &text));
    // Positions 0 and 1 are one object; position 2 is another.
    let named = rig.reader("p").named_objects().unwrap();
    assert_eq!(
        named.iter().map(|n| n.ordinal).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert_eq!(named[0].sha256, named[1].sha256);
    assert_ne!(named[0].sha256, named[2].sha256);
    assert_eq!(
        named.iter().map(|n| n.size).collect::<Vec<_>>(),
        [MAX as u64, MAX as u64, 1]
    );
    assert!(named.iter().all(|n| n.task == "t"));
    assert_eq!(
        manifest(&rig, "t")["sha256"],
        BlobHash::of(text.as_bytes()).to_string()
    );
    assert_eq!(rig.objects().len(), 2);
    assert_eq!(rig.registrations("p").len(), 2);
    assert!(rig.reader("p").read_retry("t").unwrap().unwrap().error == text);
    drop(text);

    let good = manifest(&rig, "t");
    // Dropping one occurrence is a count error: the objects alone cannot tell.
    edit_chunks(&rig, "t", |chunks| {
        chunks.pop();
    });
    is_corrupt(rig.reader("p").read_retry("t"), "chunk count");
    edit_chunks(&rig, "t", |chunks| {
        *chunks = good["chunks"].as_array().unwrap().clone()
    });
    // A reordered manifest is refused before any object is opened.
    edit_chunks(&rig, "t", |chunks| chunks.swap(1, 2));
    is_corrupt(rig.reader("p").read_retry("t"), "chunk size");
    edit_chunks(&rig, "t", |chunks| {
        *chunks = good["chunks"].as_array().unwrap().clone()
    });
    // A damaged and then a missing later object are damage, never truncation.
    let later = manifest(&rig, "t")["chunks"][2]["sha256"]
        .as_str()
        .unwrap()
        .to_owned();
    std::fs::write(rig.object_path(&later), b"x").unwrap();
    is_corrupt(rig.reader("p").read_retry("t"), "chunk object");
    std::fs::remove_file(rig.object_path(&later)).unwrap();
    is_corrupt(rig.reader("p").read_retry("t"), "chunk object");
}
