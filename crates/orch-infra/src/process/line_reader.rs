//! The stdout line splitters: the shared reader and pi's private reader.
//!
//! These are byte-level newline splitters, **not** text readers, and
//! deliberately not `AsyncBufReadExt::lines()`:
//!
//! 1. the delimiter is `0x0A` only — a trailing `\r` is **kept**;
//! 2. zero-length lines are **dropped**;
//! 3. a trailing fragment with no final newline **is** yielded;
//! 4. each line is capped at [`MAX_LINE_LEN`] UTF-16 code units.
//!
//! Pi opts out of (1) and (4). [`read_bounded_lines`] replaces (4) with a hard
//! limit: a frame over it fails the stream instead of being truncated.

use std::io;

use futures::Stream;
use tokio::io::{AsyncRead, AsyncReadExt};

/// Max stdout line length before truncation (16 KB).
///
/// First layer of a three-layer cap: `read_lines` (16 KB) →
/// `serialize_event_data` (8 KB) → bus emit (4 KB). A truncated line produces
/// invalid JSON, which every adapter's parse fallback turns into a raw
/// `output` event.
pub const MAX_LINE_LEN: usize = 16384;

/// A stdout frame went over the limit given to [`read_bounded_lines`].
///
/// Carried inside the [`io::Error`] the stream yields (kind `InvalidData`);
/// [`is_frame_too_long`] recognises it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameTooLong {
    pub limit: usize,
}

impl std::fmt::Display for FrameTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "stdout frame exceeds {} bytes", self.limit)
    }
}

impl std::error::Error for FrameTooLong {}

/// Whether a stream error is a [`FrameTooLong`] rather than a failed read.
pub fn is_frame_too_long(err: &io::Error) -> bool {
    err.get_ref()
        .is_some_and(|inner| inner.is::<FrameTooLong>())
}

/// Read size per `read` call. Invisible to the caller: the splitter buffers
/// across chunk boundaries, so no line depends on how the kernel chunks the
/// pipe.
const READ_CHUNK: usize = 16384;

/// Maximum retained bytes per diagnostic stdout/stderr stream.
pub const DIAGNOSTIC_OUTPUT_BYTES: usize = 64 * 1024;

/// Retain a bounded prefix while draining the rest so a full pipe cannot
/// deadlock a child. Both child streams must be drained concurrently.
pub async fn read_bounded_output(
    mut reader: impl AsyncRead + Unpin,
    limit: usize,
) -> io::Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            return Ok(output);
        }
        let keep = n.min(limit - output.len());
        output.extend_from_slice(&chunk[..keep]);
    }
}

/// Truncate to [`MAX_LINE_LEN`] **UTF-16 code units**, because the cap counts
/// code units rather than bytes or chars.
///
/// One unavoidable divergence: JS can slice *inside* a surrogate pair and keep
/// the lone high surrogate, which a Rust `String` cannot hold, so a character
/// straddling the boundary is dropped whole. It takes a >16 KiB line with a
/// non-BMP character at exactly the cut point to observe, and the line is
/// invalid JSON either way.
fn cap_line(line: String) -> String {
    if line.len() <= MAX_LINE_LEN {
        // A byte length within the cap bounds the UTF-16 length too: UTF-8
        // never uses fewer bytes than the UTF-16 units it encodes.
        return line;
    }

    let mut units = 0usize;
    for (offset, ch) in line.char_indices() {
        let width = ch.len_utf16();
        if units + width > MAX_LINE_LEN {
            let mut capped = line;
            capped.truncate(offset);
            return capped;
        }
        units += width;
    }
    line
}

/// The shared reader used by every adapter except pi.
pub fn read_lines<R>(reader: R) -> impl Stream<Item = io::Result<String>> + Send
where
    R: AsyncRead + Unpin + Send + 'static,
{
    read_framed(reader, true, false, None)
}

/// A reader with no truncation: a frame is delivered whole, or the stream
/// fails with [`FrameTooLong`] once a frame exceeds `max_frame_bytes`.
///
/// The count excludes the terminating LF and is enforced as bytes arrive, so a
/// frame with no LF at all fails as soon as it is one byte over, and at most
/// `max_frame_bytes` plus one read chunk is ever buffered. Otherwise it splits
/// as [`read_lines`] does (LF only, trailing `\r` kept, empty lines dropped, a
/// final fragment without an LF yielded).
pub fn read_bounded_lines<R>(
    reader: R,
    max_frame_bytes: usize,
) -> impl Stream<Item = io::Result<String>> + Send
where
    R: AsyncRead + Unpin + Send + 'static,
{
    read_framed(reader, false, false, Some(max_frame_bytes))
}

/// Pi's reader: no 16 KB cap (its `agent_end` frame carries the whole
/// transcript and truncating it would corrupt the terminal event) and a
/// trailing `\r` is stripped.
pub fn read_pi_lines<R>(reader: R) -> impl Stream<Item = io::Result<String>> + Send
where
    R: AsyncRead + Unpin + Send + 'static,
{
    read_framed(reader, false, true, None)
}

fn read_framed<R>(
    mut reader: R,
    cap: bool,
    strip_cr: bool,
    max_frame_bytes: Option<usize>,
) -> impl Stream<Item = io::Result<String>> + Send
where
    R: AsyncRead + Unpin + Send + 'static,
{
    async_stream::try_stream! {
        let mut pending: Vec<u8> = Vec::new();
        let mut chunk = vec![0u8; READ_CHUNK];

        loop {
            let read = reader.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            // Everything in `pending` before this read has no LF, so only the
            // new bytes need scanning.
            let mut search_from = pending.len();
            pending.extend_from_slice(&chunk[..read]);

            let mut offset = 0;
            while let Some(found) = pending[search_from..].iter().position(|b| *b == b'\n') {
                let newline = search_from + found;
                check_frame(max_frame_bytes, newline - offset)?;
                // `newline > offset` drops empty lines.
                if newline > offset {
                    yield decode(&pending[offset..newline], cap, strip_cr);
                }
                offset = newline + 1;
                search_from = offset;
            }
            // The unterminated remainder is the start of a frame that may
            // never end, so it is bounded now, not when its LF arrives.
            check_frame(max_frame_bytes, pending.len() - offset)?;
            pending.drain(..offset);
        }

        // Flush the last line when the stream ended without a newline.
        if !pending.is_empty() {
            let line = decode(&pending, cap, strip_cr);
            // pi guards the flush with `if (line)`, which only matters for a
            // remainder that decodes to nothing; the shared reader does not.
            if !strip_cr || !line.is_empty() {
                yield line;
            }
        }
    }
}

fn check_frame(limit: Option<usize>, frame_bytes: usize) -> io::Result<()> {
    match limit {
        Some(limit) if frame_bytes > limit => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            FrameTooLong { limit },
        )),
        _ => Ok(()),
    }
}

fn decode(bytes: &[u8], cap: bool, strip_cr: bool) -> String {
    // `Buffer.toString('utf-8')` substitutes U+FFFD for invalid sequences,
    // exactly as `from_utf8_lossy` does.
    let mut line = String::from_utf8_lossy(bytes).into_owned();
    if strip_cr && line.ends_with('\r') {
        line.pop();
    }
    if cap {
        line = cap_line(line);
    }
    line
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    async fn lines(input: &'static [u8]) -> Vec<String> {
        read_lines(std::io::Cursor::new(input))
            .map(|line| line.expect("cursor never fails"))
            .collect()
            .await
    }

    async fn pi_lines(input: &'static [u8]) -> Vec<String> {
        read_pi_lines(std::io::Cursor::new(input))
            .map(|line| line.expect("cursor never fails"))
            .collect()
            .await
    }

    #[tokio::test]
    async fn splits_on_newlines() {
        assert_eq!(lines(b"a\nb\nc\n").await, vec!["a", "b", "c"]);
    }

    #[tokio::test]
    async fn drops_empty_lines() {
        assert_eq!(lines(b"\n\na\n\n\nb\n").await, vec!["a", "b"]);
        assert!(lines(b"\n\n\n").await.is_empty());
    }

    #[tokio::test]
    async fn yields_a_trailing_fragment_without_a_newline() {
        assert_eq!(lines(b"a\nb").await, vec!["a", "b"]);
        assert_eq!(lines(b"only").await, vec!["only"]);
    }

    #[tokio::test]
    async fn keeps_carriage_returns() {
        assert_eq!(lines(b"a\r\nb\r").await, vec!["a\r", "b\r"]);
    }

    #[tokio::test]
    async fn pi_strips_a_trailing_carriage_return() {
        assert_eq!(pi_lines(b"a\r\nb\r").await, vec!["a", "b"]);
    }

    #[tokio::test]
    async fn reassembles_lines_split_across_reads() {
        // Longer than READ_CHUNK so the splitter has to buffer across reads.
        let payload: &'static [u8] = Box::leak(
            format!("{}\n{}\n", "a".repeat(20_000), "b".repeat(5))
                .into_bytes()
                .into_boxed_slice(),
        );
        let got = lines(payload).await;
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].len(), MAX_LINE_LEN);
        assert_eq!(got[1], "bbbbb");
    }

    #[tokio::test]
    async fn caps_long_lines_but_pi_does_not() {
        let payload: &'static [u8] = Box::leak(
            format!("{}\n", "x".repeat(20_000))
                .into_bytes()
                .into_boxed_slice(),
        );
        assert_eq!(lines(payload).await[0].len(), MAX_LINE_LEN);
        assert_eq!(pi_lines(payload).await[0].len(), 20_000);
    }

    #[tokio::test]
    async fn decodes_utf8_per_line_and_replaces_invalid_bytes() {
        assert_eq!(lines("héllo\n".as_bytes()).await, vec!["héllo"]);
        assert_eq!(lines(b"a\xffb\n").await, vec!["a\u{fffd}b"]);
    }

    #[test]
    fn the_cap_counts_utf16_code_units_not_bytes() {
        // 8 192 astral characters = 16 384 UTF-16 units = exactly the cap,
        // but 32 768 bytes.
        let at_cap = "\u{1f600}".repeat(8_192);
        assert_eq!(cap_line(at_cap.clone()), at_cap);

        let over_cap = format!("{at_cap}\u{1f600}");
        assert_eq!(cap_line(over_cap), at_cap);

        // A character straddling the boundary is dropped whole.
        let straddling = format!("{}\u{1f600}", "x".repeat(MAX_LINE_LEN - 1));
        assert_eq!(cap_line(straddling), "x".repeat(MAX_LINE_LEN - 1));
    }

    #[test]
    fn the_cap_leaves_short_lines_alone() {
        assert_eq!(cap_line("short".to_owned()), "short");
        let exact = "y".repeat(MAX_LINE_LEN);
        assert_eq!(cap_line(exact.clone()), exact);
    }

    // ── The bounded reader (#761) ────────────────────────────────────────

    /// Serves `chunks` one read at a time, so a test controls exactly where
    /// the kernel would have split the pipe.
    struct Chunks(std::collections::VecDeque<Vec<u8>>);

    impl Chunks {
        fn new<I: IntoIterator<Item = Vec<u8>>>(chunks: I) -> Self {
            Chunks(chunks.into_iter().collect())
        }

        /// `bytes` cut into reads of `size`.
        fn split(bytes: &[u8], size: usize) -> Self {
            Chunks::new(bytes.chunks(size).map(<[u8]>::to_vec))
        }
    }

    impl AsyncRead for Chunks {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            if let Some(mut next) = self.0.pop_front() {
                let take = next.len().min(buf.remaining());
                buf.put_slice(&next[..take]);
                if take < next.len() {
                    self.0.push_front(next.split_off(take));
                }
            }
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// Never ends and never contains an LF; counts what was asked of it.
    /// A reader that does not stop it is failed, not left to grow without
    /// bound, so a broken limit fails the test instead of exhausting memory.
    struct Endless(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    const RUNAWAY_BYTES: usize = 8 * CLAUDE_LIMIT;

    impl AsyncRead for Endless {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            if self.0.load(std::sync::atomic::Ordering::SeqCst) >= RUNAWAY_BYTES {
                return std::task::Poll::Ready(Err(io::Error::other("runaway reader")));
            }
            let n = buf.remaining();
            buf.put_slice(&vec![b'x'; n]);
            self.0.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
            std::task::Poll::Ready(Ok(()))
        }
    }

    /// Every item the bounded reader yields, in order: `Ok` frames, then the
    /// error that ended the stream, if any.
    async fn bounded(
        reader: impl AsyncRead + Unpin + Send + 'static,
        limit: usize,
    ) -> Vec<Result<String, bool>> {
        read_bounded_lines(reader, limit)
            .map(|item| item.map_err(|err| is_frame_too_long(&err)))
            .collect()
            .await
    }

    const CLAUDE_LIMIT: usize = 1_048_576;

    #[tokio::test]
    async fn a_bounded_frame_of_exactly_the_limit_is_delivered_whole() {
        for chunk in [1, 7, 4_096, READ_CHUNK, READ_CHUNK + 1, 1 << 20] {
            let mut input = vec![b'a'; 100];
            input.push(b'\n');
            let got = bounded(Chunks::split(&input, chunk), 100).await;
            assert_eq!(got, vec![Ok("a".repeat(100))], "chunk {chunk}");
        }
    }

    #[tokio::test]
    async fn a_bounded_frame_one_byte_over_fails_wherever_the_reads_split() {
        for chunk in [1, 7, 4_096, READ_CHUNK, READ_CHUNK + 1, 1 << 20] {
            let mut input = vec![b'a'; 101];
            input.push(b'\n');
            let got = bounded(Chunks::split(&input, chunk), 100).await;
            assert_eq!(got, vec![Err(true)], "chunk {chunk}");
        }
    }

    #[tokio::test]
    async fn the_limit_excludes_the_lf_but_counts_a_carriage_return() {
        // 99 bytes plus CR is 100: at the limit. The LF is never counted.
        let mut at_limit = vec![b'a'; 99];
        at_limit.extend_from_slice(b"\r\n");
        assert_eq!(
            bounded(Chunks::split(&at_limit, 3), 100).await,
            vec![Ok(format!("{}\r", "a".repeat(99)))]
        );
        let mut over = vec![b'a'; 100];
        over.extend_from_slice(b"\r\n");
        assert_eq!(bounded(Chunks::split(&over, 3), 100).await, vec![Err(true)]);
    }

    #[tokio::test]
    async fn an_unterminated_frame_fails_as_soon_as_it_is_one_byte_over() {
        // Exactly the limit and then EOF: the trailing fragment is yielded.
        let at_limit = Chunks::new([vec![b'a'; 100]]);
        assert_eq!(bounded(at_limit, 100).await, vec![Ok("a".repeat(100))]);

        let over = Chunks::new([vec![b'a'; 101]]);
        assert_eq!(bounded(over, 100).await, vec![Err(true)]);

        // No LF ever arrives and the stream does not end: the failure cannot
        // wait for either.
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut stream = Box::pin(read_bounded_lines(Endless(reads), 100));
        let item = stream.next().await.expect("an item");
        assert!(is_frame_too_long(&item.expect_err("over the limit")));
        assert!(
            stream.next().await.is_none(),
            "the stream ends at the error"
        );
    }

    #[tokio::test]
    async fn an_endless_unterminated_stream_is_cut_off_with_bounded_buffering() {
        let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut stream = Box::pin(read_bounded_lines(Endless(reads.clone()), CLAUDE_LIMIT));
        let item = stream.next().await.expect("an item");
        assert!(is_frame_too_long(&item.expect_err("over the limit")));
        // It stopped reading within one chunk of the limit: it neither
        // buffered nor consumed without bound.
        let consumed = reads.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            (CLAUDE_LIMIT + 1..=CLAUDE_LIMIT + READ_CHUNK).contains(&consumed),
            "{consumed}"
        );
    }

    #[tokio::test]
    async fn frames_before_an_oversized_one_are_still_delivered_in_order() {
        let mut input = b"first\nsecond\n".to_vec();
        input.extend(vec![b'z'; 11]);
        input.extend_from_slice(b"\nnever\n");
        assert_eq!(
            bounded(Chunks::split(&input, 5), 10).await,
            vec![Ok("first".into()), Ok("second".into()), Err(true)]
        );
    }

    #[tokio::test]
    async fn a_frame_past_the_old_cap_is_delivered_untruncated() {
        for size in [MAX_LINE_LEN + 1, 20_000, 300_000, CLAUDE_LIMIT] {
            let frame = "y".repeat(size);
            let input = format!("{frame}\n").into_bytes();
            let got = bounded(Chunks::split(&input, READ_CHUNK), CLAUDE_LIMIT).await;
            assert_eq!(got, vec![Ok(frame)], "{size} bytes");
        }
    }

    #[tokio::test]
    async fn the_limit_is_in_bytes_not_characters() {
        // 40 astral characters are 160 bytes (and 80 UTF-16 units).
        let frame = "\u{1f600}".repeat(40);
        let input = format!("{frame}\n").into_bytes();
        assert_eq!(
            bounded(Chunks::split(&input, 9), 160).await,
            vec![Ok(frame)]
        );
        assert_eq!(
            bounded(Chunks::split(&input, 9), 159).await,
            vec![Err(true)]
        );
    }

    #[tokio::test]
    async fn the_bounded_reader_splits_as_the_shared_reader_does() {
        let input = b"\n\na\r\nb\n\n\xffc\nlast";
        let got = bounded(Chunks::split(input, 2), CLAUDE_LIMIT).await;
        assert_eq!(
            got,
            vec![
                Ok("a\r".into()),
                Ok("b".into()),
                Ok("\u{fffd}c".into()),
                Ok("last".into()),
            ]
        );
    }

    #[tokio::test]
    async fn a_failed_read_is_not_reported_as_an_oversized_frame() {
        struct Broken;
        impl AsyncRead for Broken {
            fn poll_read(
                self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                _: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<io::Result<()>> {
                std::task::Poll::Ready(Err(io::Error::other("boom")))
            }
        }
        assert_eq!(bounded(Broken, 10).await, vec![Err(false)]);
    }

    #[tokio::test]
    async fn the_shared_and_pi_readers_still_ignore_frame_size() {
        // 2 MiB with no LF: the shared reader caps it, pi's keeps it, and
        // neither fails.
        let frame = vec![b'q'; 2 * CLAUDE_LIMIT];
        let shared: Vec<_> = read_lines(Chunks::split(&frame, READ_CHUNK))
            .map(|line| line.expect("no error"))
            .collect()
            .await;
        assert_eq!(shared, vec!["q".repeat(MAX_LINE_LEN)]);
        let pi: Vec<_> = read_pi_lines(Chunks::split(&frame, READ_CHUNK))
            .map(|line| line.expect("no error"))
            .collect()
            .await;
        assert_eq!(pi, vec!["q".repeat(2 * CLAUDE_LIMIT)]);
    }
}
