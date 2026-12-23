//! Inactive export header, manifest and blob projection checks.
mod manifest;
mod roundtrip;

const HEADER_BYTES: usize = 100;
const PAGE_BYTES: u16 = 4096;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("export_header")]
pub(super) struct InvalidExportHeader;

/// Check the supplied prefix and total file length before a caller opens SQLite.
pub(super) fn check_header(prefix: &[u8], file_len: u64) -> Result<(), InvalidExportHeader> {
    let Some(header) = prefix.first_chunk::<HEADER_BYTES>() else {
        return Err(InvalidExportHeader);
    };
    let page_bytes = PAGE_BYTES.to_be_bytes();
    if header[..16] != *b"SQLite format 3\0"
        || header[16..18] != page_bytes
        || header[18..20] != [1, 1] // Rollback-journal write and read versions.
        || header[60..64] != 1u32.to_be_bytes()
        || header[68..72] != *b"ORCX"
        || file_len < u64::from(PAGE_BYTES)
        || !file_len.is_multiple_of(u64::from(PAGE_BYTES))
    {
        return Err(InvalidExportHeader);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn export_prefix() -> [u8; 100] {
        let mut header = [0; 100];
        header[..16].copy_from_slice(b"SQLite format 3\0");
        header[16..20].copy_from_slice(&[0x10, 0x00, 1, 1]);
        header[63] = 1;
        header[68..72].copy_from_slice(b"ORCX");
        header
    }

    #[test]
    fn accepts_whole_pages_with_the_export_header() {
        let header = export_prefix();
        assert_eq!(check_header(&header, 4096), Ok(()));
        assert_eq!(check_header(&header, 8192), Ok(()));
    }

    #[test]
    fn rejects_short_prefix_and_non_page_lengths() {
        let header = export_prefix();
        for len in 0..header.len() {
            assert_eq!(check_header(&header[..len], 4096), Err(InvalidExportHeader));
        }
        for len in [0, 100, 4095, 4097, 8191, u64::MAX] {
            assert_eq!(check_header(&header, len), Err(InvalidExportHeader));
        }
    }

    #[test]
    fn refuses_each_changed_format_field_as_export_header() {
        let header = export_prefix();
        for offset in (0..20).chain(60..64).chain(68..72) {
            let mut bad = header;
            bad[offset] ^= 1;
            let error = check_header(&bad, 4096).unwrap_err();
            assert_eq!(error.to_string(), "export_header", "offset {offset}");
        }
        for versions in [[1, 2], [2, 1], [2, 2]] {
            let mut wal = header;
            wal[18..20].copy_from_slice(&versions);
            assert_eq!(check_header(&wal, 4096), Err(InvalidExportHeader));
        }
    }
}
