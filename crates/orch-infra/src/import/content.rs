//! Constant-space authentication of registered destination bytes. This is a
//! content barrier, separate from native format/projection validation.
use crate::blob::{BlobHash, MAX_BLOB_BYTES};
use crate::data_dir::confined::{ConfinedDir, FileAccess};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use std::io::Read;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn damaged<T>() -> Result<T> {
    Err("invalid native import destination".into())
}

fn hash(text: &str) -> Result<BlobHash> {
    // Check length before parsing: InvalidHash owns its rejected input.
    if text.len() != 64 {
        return damaged();
    }
    text.parse().or_else(|_| damaged())
}

/// No constructor that creates blob directories is used by this reader. Every
/// path component comes from a parsed digest; no stored path is followed.
fn object(root: &ConfinedDir, name: &str, size: i64) -> Result<()> {
    let expected = hash(name)?;
    if !(0..=MAX_BLOB_BYTES as i64).contains(&size) {
        return damaged();
    }
    let mut file = root
        .open_dir("blobs")?
        .open_dir("sha256")?
        .open_dir(&name[..2])?
        .open_dir(&name[2..4])?
        .open_file(name, FileAccess::Read)?;
    let mut buffer = [0u8; 8192];
    let mut digest = Sha256::new();
    let mut seen = 0u64;
    loop {
        let n = match file.read(&mut buffer) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if n == 0 {
            break;
        }
        seen += n as u64;
        if seen > size as u64 {
            return damaged();
        }
        digest.update(&buffer[..n]);
    }
    if seen != size as u64 || BlobHash::from_digest(digest.finalize().into()) != expected {
        return damaged();
    }
    Ok(())
}

pub fn verify(conn: &Connection, root: &ConfinedDir, project: &str) -> Result<()> {
    // Borrow cells from SQLite rather than allocating a Vec/String for a blob,
    // payload or key. Memory does not grow with object or project size, and no
    // retained allocation is introduced into the selected importer ledger.
    let mut statement =
        conn.prepare("SELECT sha256,size,storage_location FROM blobs WHERE project_id=?1")?;
    let mut rows = statement.query([project])?;
    while let Some(row) = rows.next()? {
        if row.get_ref(2)?.as_str()? != "disk" {
            return damaged();
        }
        object(root, row.get_ref(0)?.as_str()?, row.get(1)?)?;
    }
    for query in [
        "SELECT detail,detail_bytes,detail_sha256 FROM task_details WHERE project_id=?1 AND detail IS NOT NULL",
        "SELECT detail,detail_bytes,detail_sha256 FROM entity_details WHERE project_id=?1 AND detail IS NOT NULL",
    ] {
        let mut statement = conn.prepare(query)?;
        let mut rows = statement.query([project])?;
        while let Some(row) = rows.next()? {
            let bytes = row.get_ref(0)?.as_str()?.as_bytes();
            let size: i64 = row.get(1)?;
            if size < 0
                || size as u64 != bytes.len() as u64
                || BlobHash::of(bytes) != hash(row.get_ref(2)?.as_str()?)?
            {
                return damaged();
            }
        }
    }
    // These mappings intentionally have no FK. Authenticate every registration
    // edge even when the blob row has disappeared (and the blob walk is empty).
    for query in [
        "SELECT EXISTS(SELECT 1 FROM task_attachments r LEFT JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256 WHERE r.project_id=?1 AND b.sha256 IS NULL)",
        "SELECT EXISTS(SELECT 1 FROM task_blob_refs r LEFT JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256 WHERE r.project_id=?1 AND (b.sha256 IS NULL OR b.size<>r.size OR b.storage_location<>'disk'))",
        "SELECT EXISTS(SELECT 1 FROM entity_blob_refs r LEFT JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256 WHERE r.project_id=?1 AND (b.sha256 IS NULL OR b.size<>r.size OR b.storage_location<>'disk'))",
        "SELECT EXISTS(SELECT 1 FROM retry_blob_refs r LEFT JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256 WHERE r.project_id=?1 AND (b.sha256 IS NULL OR b.size<>r.size OR b.storage_location<>'disk'))",
    ] {
        if conn.query_row(query, [project], |row| row.get::<_, bool>(0))? {
            return damaged();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{blob::DiskBlobStore, sqlite::migrations};

    fn database() -> Connection {
        let connection = Connection::open_in_memory().unwrap();
        for sql in [
            migrations::INITIAL_SCHEMA,
            migrations::ATTENTION_FACTS,
            migrations::TASK_FORMAT,
            migrations::AGENT_TEAM_RUN,
            migrations::CONTEXT_CONFIG_TEMPLATE_GOAL,
            migrations::MESSAGE_FORMAT,
            migrations::RETRY_OCCURRENCES,
        ] {
            connection.execute_batch(sql).unwrap();
        }
        connection
    }
    fn register(connection: &Connection, hash: &BlobHash, size: usize, location: &str) {
        connection
            .execute(
                "INSERT INTO blobs(project_id,sha256,size,storage_location,created_at) VALUES('p',?1,?2,?3,0)",
                rusqlite::params![hash.to_string(), size as i64, location],
            )
            .unwrap();
    }

    #[test]
    fn every_registered_byte_and_registration_edge_is_authenticated() {
        let bytes = b"synthetic registered bytes";
        let dir = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(dir.path()).unwrap();
        let hash = DiskBlobStore::open(&root).unwrap().put(bytes).unwrap();
        let name = hash.to_string();
        let blob = dir
            .path()
            .join("blobs/sha256")
            .join(&name[..2])
            .join(&name[2..4])
            .join(&name);
        let connection = database();
        // Nothing registered: nothing to authenticate.
        verify(&connection, &root, "p").unwrap();
        register(&connection, &hash, bytes.len(), "disk");
        verify(&connection, &root, "p").unwrap();
        // Another project's registrations are not this project's bytes.
        verify(&connection, &root, "other").unwrap();
        std::fs::write(&blob, vec![b'X'; bytes.len()]).unwrap();
        assert!(verify(&connection, &root, "p").is_err(), "same length");
        std::fs::write(&blob, [bytes.as_slice(), b"+"].concat()).unwrap();
        assert!(verify(&connection, &root, "p").is_err(), "longer");
        std::fs::write(&blob, &bytes[..4]).unwrap();
        assert!(verify(&connection, &root, "p").is_err(), "shorter");
        std::fs::remove_file(&blob).unwrap();
        assert!(verify(&connection, &root, "p").is_err(), "missing");
        std::fs::write(&blob, bytes).unwrap();
        verify(&connection, &root, "p").unwrap();
        // A registration whose blob row is gone or disagrees is damage even
        // though the byte walk has nothing to read.
        connection
            .execute(
                "INSERT INTO task_attachments(project_id,task_id,name,sha256) VALUES('p','t','n',?1)",
                [BlobHash::of(b"unregistered").to_string()],
            )
            .unwrap();
        assert!(verify(&connection, &root, "p").is_err(), "dangling edge");
        connection
            .execute("DELETE FROM task_attachments", [])
            .unwrap();
        connection
            .execute("UPDATE blobs SET storage_location='inline'", [])
            .unwrap();
        assert!(verify(&connection, &root, "p").is_err(), "not on disk");
    }
}
