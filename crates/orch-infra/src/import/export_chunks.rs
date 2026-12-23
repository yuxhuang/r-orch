//! R114's streaming check of one blob's ordered export rows.

use sha2::{Digest, Sha256};

use crate::blob::BlobHash;

pub(super) const CHUNK_BYTES: u64 = 1_048_576;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum InvalidExportBlob {
    #[error("export blob chunk number is out of sequence")]
    ChunkNumber,
    #[error("export blob chunk has the wrong size")]
    ChunkSize,
    #[error("export blob ended before all its chunks arrived")]
    Incomplete,
    #[error("export blob digest does not match")]
    Digest,
}

pub(super) struct BlobChunks {
    expected: BlobHash,
    remaining: u64,
    next: i64,
    hasher: Sha256,
}

impl BlobChunks {
    pub(super) fn new(expected: BlobHash, length: u64) -> Self {
        Self {
            expected,
            remaining: length,
            next: 0,
            hasher: Sha256::new(),
        }
    }

    /// Consume the previous state so a rejected row cannot be skipped and the
    /// same validation then completed. The caller supplies each borrowed chunk.
    pub(super) fn push(mut self, number: i64, bytes: &[u8]) -> Result<Self, InvalidExportBlob> {
        if number != self.next {
            return Err(InvalidExportBlob::ChunkNumber);
        }
        let size = bytes.len() as u64;
        if size != self.remaining.min(CHUNK_BYTES) || (self.remaining == 0 && self.next != 0) {
            return Err(InvalidExportBlob::ChunkSize);
        }
        self.hasher.update(bytes);
        self.remaining -= size;
        self.next += 1;
        Ok(self)
    }

    /// Call at the end of this blob's rows, including for an empty blob.
    pub(super) fn finish(self) -> Result<(), InvalidExportBlob> {
        if self.next == 0 || self.remaining != 0 {
            return Err(InvalidExportBlob::Incomplete);
        }
        if BlobHash::from_digest(self.hasher.finalize().into()) != self.expected {
            return Err(InvalidExportBlob::Digest);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_exact_and_partial_final_chunks() {
        let bytes = vec![b'x'; 1_048_576];
        for len in [1, bytes.len() - 1, bytes.len()] {
            assert_eq!(
                BlobChunks::new(BlobHash::of(&bytes[..len]), len as u64)
                    .push(0, &bytes[..len])
                    .unwrap()
                    .finish(),
                Ok(())
            );
        }

        let digest = "56c8a5b6a4fb60400890961be33dbd0b282ede8638910aa613fd7678c223aa08";
        assert_eq!(
            BlobChunks::new(digest.parse().unwrap(), CHUNK_BYTES + 1)
                .push(0, &bytes)
                .unwrap()
                .push(1, b"y")
                .unwrap()
                .finish(),
            Ok(())
        );

        let digest = "6932fd31e5daf4739b9fa78ff777b2831b0995cc1d0b0093cac80601902013bc";
        assert_eq!(
            BlobChunks::new(digest.parse().unwrap(), 2 * CHUNK_BYTES)
                .push(0, &bytes)
                .unwrap()
                .push(1, &bytes)
                .unwrap()
                .finish(),
            Ok(())
        );
    }

    #[test]
    fn accepts_empty_blob_only_as_one_empty_chunk() {
        let empty = BlobHash::of(b"");
        assert_eq!(
            BlobChunks::new(empty, 0).finish(),
            Err(InvalidExportBlob::Incomplete)
        );
        assert_eq!(
            BlobChunks::new(empty, 0).push(0, b"").unwrap().finish(),
            Ok(())
        );
        assert_eq!(
            BlobChunks::new(empty, 0).push(0, b"x").err(),
            Some(InvalidExportBlob::ChunkSize)
        );
        assert_eq!(
            BlobChunks::new(empty, 0)
                .push(0, b"")
                .unwrap()
                .push(1, b"")
                .err(),
            Some(InvalidExportBlob::ChunkSize)
        );
    }

    #[test]
    fn rejects_wrong_initial_number_duplicate_and_gap() {
        let bytes = vec![b'x'; 1_048_576];
        let hash = BlobHash::of(&bytes);
        for number in [-1, 1] {
            assert_eq!(
                BlobChunks::new(hash, CHUNK_BYTES)
                    .push(number, &bytes)
                    .err(),
                Some(InvalidExportBlob::ChunkNumber)
            );
        }
        for number in [0, 2] {
            assert_eq!(
                BlobChunks::new(hash, CHUNK_BYTES + 1)
                    .push(0, &bytes)
                    .unwrap()
                    .push(number, b"y")
                    .err(),
                Some(InvalidExportBlob::ChunkNumber)
            );
        }
    }

    #[test]
    fn rejects_short_oversize_missing_and_extra_chunks() {
        let bytes = vec![b'x'; 1_048_577];
        let hash = BlobHash::of(&bytes);
        for len in [0, 1_048_575, 1_048_577] {
            assert_eq!(
                BlobChunks::new(hash, CHUNK_BYTES + 1)
                    .push(0, &bytes[..len])
                    .err(),
                Some(InvalidExportBlob::ChunkSize)
            );
        }
        let first = || {
            BlobChunks::new(hash, CHUNK_BYTES + 1)
                .push(0, &bytes[..1_048_576])
                .unwrap()
        };
        assert_eq!(first().finish(), Err(InvalidExportBlob::Incomplete));
        for tail in [b"".as_slice(), b"xx"] {
            assert_eq!(
                first().push(1, tail).err(),
                Some(InvalidExportBlob::ChunkSize)
            );
        }
        assert_eq!(
            first().push(1, b"x").unwrap().push(2, b"").err(),
            Some(InvalidExportBlob::ChunkSize)
        );
    }

    #[test]
    fn rejects_a_digest_mismatch_after_valid_chunk_sizes() {
        let hash = BlobHash::of(b"abc");
        assert_eq!(
            BlobChunks::new(hash, 3).push(0, b"abd").unwrap().finish(),
            Err(InvalidExportBlob::Digest)
        );
    }
}
