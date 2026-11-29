use super::*;
use crate::store::blob::{BlobStore, BlobStreamHasher};
use std::cell::Cell;
use std::sync::atomic::AtomicUsize;

// Synthetic streaming capability: the core owns ordering/length/UTF-8 checks,
// while object content verification belongs to the injected BlobStore.
struct Objects {
    parts: Vec<Vec<u8>>,
    reads: AtomicUsize,
    swallow: bool,
    fail_read: bool,
    skip_hasher: bool,
}

impl Objects {
    fn new(parts: &[&[u8]]) -> Self {
        Self {
            parts: parts.iter().map(|part| part.to_vec()).collect(),
            reads: AtomicUsize::new(0),
            swallow: false,
            fail_read: false,
            skip_hasher: false,
        }
    }
}

// A constant-space fingerprint, deliberately not a cryptographic implementation.
#[derive(Default)]
struct Fingerprint(u64);
impl BlobStreamHasher for Fingerprint {
    fn update(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = self.0.wrapping_mul(31).wrapping_add(u64::from(*byte));
        }
    }
    fn matches(&self, expected: &str) -> bool {
        self.0.to_string() == expected
    }
}

fn native_failure() -> RetryStreamError {
    StoreError::Backend(crate::Error::Io {
        context: "synthetic cursor failure".into(),
        path: None,
        source: std::io::Error::from_raw_os_error(5),
    })
    .into()
}

fn assert_native(result: Result<()>) {
    match result {
        Err(RetryStreamError::Store(StoreError::Backend(crate::Error::Io { source, .. }))) => {
            assert_eq!(source.raw_os_error(), Some(5));
        }
        other => panic!("lost native failure: {other:?}"),
    }
}

impl BlobStore for Objects {
    type Hash = usize;
    type Error = std::io::Error;

    fn put(&self, _: &[u8]) -> std::io::Result<usize> {
        panic!("stream verifier must not publish")
    }
    fn get(&self, _: &usize) -> std::io::Result<Vec<u8>> {
        panic!("stream verifier must not load a whole object")
    }
    fn remove(&self, _: &usize) -> std::io::Result<bool> {
        panic!("stream verifier must not delete")
    }
    fn read_windowed(
        &self,
        hash: &usize,
        _: &mut [u8],
        _: &CancellationToken,
        consume: &mut dyn FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.fail_read {
            return Err(native_failure());
        }
        // Deliberately allow oversized and repeated callbacks. The verifier must
        // reject them even when a broken capability swallows the callback error.
        let result = consume(&self.parts[*hash]);
        if self.swallow {
            let _ = consume(&self.parts[*hash]);
            Ok(())
        } else {
            result
        }
    }
    fn with_stream_hasher(
        &self,
        work: &mut dyn FnMut(&mut dyn BlobStreamHasher) -> Result<()>,
    ) -> Result<()> {
        if self.skip_hasher {
            return Ok(());
        }
        let result = work(&mut Fingerprint::default());
        if self.swallow { Ok(()) } else { result }
    }
}

#[test]
fn pull_delivers_before_fetching_the_next_owned_occurrence() {
    let store = Objects::new(&[b"a", b"b"]);
    let delivered = Cell::new(0);
    let mut pulls = 0;
    let mut next = || {
        assert_eq!(delivered.get(), pulls, "metadata read ahead of the sink");
        let row = match pulls {
            0 | 2 => Some((0, 1)),
            1 => Some((1, 1)),
            _ => None,
        };
        pulls += 1;
        Ok(row)
    };
    let mut output = Vec::new();
    verify_retry_object_stream(
        &store,
        "96352",
        &mut next,
        3,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |part| {
            output.extend_from_slice(part);
            delivered.set(delivered.get() + 1);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(output, b"aba");
    assert_eq!(pulls, 4);
    assert_eq!(store.reads.load(Ordering::SeqCst), 3);
}

#[test]
fn pull_handles_many_occurrences_without_retaining_metadata() {
    let store = Objects::new(&[b"\0"]);
    let mut remaining = 50_001;
    let mut delivered = 0;
    verify_retry_object_stream(
        &store,
        "0",
        &mut || {
            if remaining == 0 {
                return Ok(None);
            }
            remaining -= 1;
            Ok(Some((0, 1)))
        },
        50_001,
        &mut [0; 1],
        &CancellationToken::new(),
        &mut |part| {
            delivered += part.len();
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(delivered, 50_001);
    assert_eq!(store.reads.load(Ordering::SeqCst), 50_001);
}

#[test]
fn pull_preserves_native_cursor_failure_even_if_hasher_swallows_it() {
    let mut store = Objects::new(&[b"a"]);
    store.swallow = true;
    let mut pulls = 0;
    let mut callbacks = 0;
    assert_native(verify_retry_object_stream(
        &store,
        "97",
        &mut || {
            pulls += 1;
            Err(native_failure())
        },
        1,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |_| {
            callbacks += 1;
            Ok(())
        },
    ));
    assert_eq!(pulls, 1);
    assert_eq!(callbacks, 0);
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
}

#[test]
fn pull_stops_at_a_cursor_failure_after_provisional_output() {
    let store = Objects::new(&[b"a"]);
    let mut pulls = 0;
    let mut output = Vec::new();
    assert_native(verify_retry_object_stream(
        &store,
        "97",
        &mut || {
            pulls += 1;
            if pulls == 1 {
                Ok(Some((0, 1)))
            } else {
                Err(native_failure())
            }
        },
        1,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |part| {
            output.extend_from_slice(part);
            Ok(())
        },
    ));
    assert_eq!(pulls, 2);
    assert_eq!(output, b"a");
}

#[test]
fn cancellation_before_or_during_pull_prevents_object_reads() {
    for before in [true, false] {
        let store = Objects::new(&[b"a"]);
        let cancel = CancellationToken::new();
        if before {
            cancel.cancel();
        }
        let mut pulls = 0;
        let result = verify_retry_object_stream(
            &store,
            "97",
            &mut || {
                pulls += 1;
                cancel.cancel();
                Ok(Some((0, 1)))
            },
            1,
            &mut [0; 8],
            &cancel,
            &mut |_| panic!("cancelled sink called"),
        );
        assert!(matches!(result, Err(RetryStreamError::Cancelled)));
        assert_eq!(pulls, usize::from(!before));
        assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn cancellation_in_sink_prevents_another_pull() {
    let store = Objects::new(&[b"a"]);
    let cancel = CancellationToken::new();
    let mut pulls = 0;
    let result = verify_retry_object_stream(
        &store,
        "97",
        &mut || {
            pulls += 1;
            assert_eq!(pulls, 1, "pulled after a terminal failure or cancellation");
            Ok(Some((0, 1)))
        },
        1,
        &mut [0; 8],
        &cancel,
        &mut |_| {
            cancel.cancel();
            Ok(())
        },
    );
    assert!(matches!(result, Err(RetryStreamError::Cancelled)));
    assert_eq!(pulls, 1);
}

#[test]
fn cancellation_at_end_of_cursor_prevents_success() {
    let store = Objects::new(&[]);
    let cancel = CancellationToken::new();
    let result = verify_retry_object_stream(
        &store,
        "0",
        &mut || {
            cancel.cancel();
            Ok(None)
        },
        0,
        &mut [0; 8],
        &cancel,
        &mut |_| panic!("unexpected output"),
    );
    assert!(matches!(result, Err(RetryStreamError::Cancelled)));
}

#[test]
fn sink_failure_is_latched_and_stops_pulling_despite_swallowed_errors() {
    let mut store = Objects::new(&[b"a"]);
    store.swallow = true;
    let mut pulls = 0;
    let mut callbacks = 0;
    assert_native(verify_retry_object_stream(
        &store,
        "97",
        &mut || {
            pulls += 1;
            assert_eq!(pulls, 1, "pulled after a terminal failure or cancellation");
            Ok(Some((0, 1)))
        },
        1,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |_| {
            callbacks += 1;
            Err(native_failure())
        },
    ));
    assert_eq!(pulls, 1);
    assert_eq!(callbacks, 1);
}

#[test]
fn native_object_failure_stops_pulling() {
    let mut store = Objects::new(&[b"a"]);
    store.fail_read = true;
    let mut pulls = 0;
    assert_native(verify_retry_object_stream(
        &store,
        "97",
        &mut || {
            pulls += 1;
            assert_eq!(pulls, 1, "pulled after a terminal failure or cancellation");
            Ok(Some((0, 1)))
        },
        1,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |_| panic!("failed object reached sink"),
    ));
    assert_eq!(pulls, 1);
}

#[test]
fn pull_checks_occurrence_lengths_whole_length_and_whole_hash() {
    for (length, expected, whole) in [(0, 1, "97"), (2, 1, "97"), (1, 2, "97"), (1, 1, "98")] {
        let store = Objects::new(&[b"a"]);
        let mut rows = [(0, length)].into_iter();
        assert!(matches!(
            verify_retry_object_stream(
                &store,
                whole,
                &mut || Ok(rows.next()),
                expected,
                &mut [0; 8],
                &CancellationToken::new(),
                &mut |_| Ok(()),
            ),
            Err(RetryStreamError::Corrupt)
        ));
    }
}

#[test]
fn pull_validates_utf8_across_occurrences_and_rejects_incomplete_or_invalid_text() {
    for (parts, whole, expected, valid) in [
        (vec![&[0xc3][..], &[0xa9][..]], "6214", 2, true),
        (vec![&[0xc3][..]], "195", 1, false),
        (vec![&[0xff][..]], "255", 1, false),
        (vec![&[0xc3][..], b"a"], "6142", 2, false),
    ] {
        let store = Objects::new(&parts);
        let mut rows = parts
            .iter()
            .enumerate()
            .map(|(i, bytes)| (i, bytes.len() as u64));
        let result = verify_retry_object_stream(
            &store,
            whole,
            &mut || Ok(rows.next()),
            expected,
            &mut [0; 8],
            &CancellationToken::new(),
            &mut |_| Ok(()),
        );
        if valid {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(RetryStreamError::Corrupt)));
        }
    }
}

#[test]
fn oversized_window_is_resource_even_when_the_store_swallows_it() {
    let bytes = vec![b'a'; RETRY_STREAM_WINDOW_BYTES + 1];
    let mut store = Objects::new(&[&bytes]);
    store.swallow = true;
    let mut rows = [(0, bytes.len() as u64)].into_iter();
    let result = verify_retry_object_stream(
        &store,
        "0",
        &mut || Ok(rows.next()),
        bytes.len() as u64,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |_| panic!("oversized part reached sink"),
    );
    assert!(matches!(result, Err(RetryStreamError::Resource)));
}

#[test]
fn a_store_that_skips_verification_cannot_report_success() {
    let mut store = Objects::new(&[]);
    store.skip_hasher = true;
    let result = verify_retry_object_stream(
        &store,
        "0",
        &mut || panic!("unexpected pull"),
        0,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |_| Ok(()),
    );
    assert!(matches!(result, Err(RetryStreamError::Corrupt)));
}

#[test]
fn legacy_wrapper_preserves_hash_parsing_and_occurrence_order() {
    let store = Objects::new(&[b"a", b"b"]);
    let mut output = Vec::new();
    verify_retry_objects(
        &store,
        "96352",
        [("0", 1), ("1", 1), ("0", 1)].into_iter(),
        3,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |part| {
            output.extend_from_slice(part);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(output, b"aba");
    let result = verify_retry_objects(
        &store,
        "0",
        [("invalid", 1)].into_iter(),
        1,
        &mut [0; 8],
        &CancellationToken::new(),
        &mut |_| panic!("invalid hash reached sink"),
    );
    assert!(matches!(result, Err(RetryStreamError::Corrupt)));
}
