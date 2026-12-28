// Project:   dfe-receiver
// File:      src/server/lumberjack/codec.rs
// Purpose:   Lumberjack v2 wire protocol frame parser and ACK encoder
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Lumberjack v2 wire protocol codec.
//!
//! Implements frame parsing for the Lumberjack v2 protocol used by
//! Elastic Beats agents (Filebeat, Winlogbeat, etc.).
//!
//! Wire format: `[version: u8 = 0x32] [frame_type: u8] [payload...]`
//!
//! Reference: <https://github.com/elastic/go-lumber/tree/master/protocol/v2>

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::error::{Error, Result};

// ---------------------------------------------------------------------------
// Protocol constants
// ---------------------------------------------------------------------------

/// Lumberjack protocol version 2.
pub const PROTOCOL_VERSION: u8 = b'2';

/// Window size frame -- declares max unacknowledged events.
pub const FRAME_WINDOW: u8 = b'W';

/// JSON data frame -- carries a JSON payload with sequence number.
pub const FRAME_JSON_DATA: u8 = b'J';

/// Compressed frame -- zlib-compressed envelope of complete inner frames.
pub const FRAME_COMPRESSED: u8 = b'C';

/// Acknowledgement frame -- sent by server to client.
pub const FRAME_ACK: u8 = b'A';

// ---------------------------------------------------------------------------
// Safety limits
// ---------------------------------------------------------------------------

/// Maximum JSON payload size per frame (16 MiB).
const MAX_PAYLOAD_SIZE: u32 = 16 * 1024 * 1024;

/// Maximum compressed frame size (32 MiB).
const MAX_COMPRESSED_SIZE: u32 = 32 * 1024 * 1024;

/// Maximum decompressed size (64 MiB).
const MAX_DECOMPRESSED_SIZE: u64 = 64 * 1024 * 1024;

/// Maximum window size (prevent absurd ack delays).
const MAX_WINDOW_SIZE: u32 = 100_000;

// ---------------------------------------------------------------------------
// Frame types
// ---------------------------------------------------------------------------

/// A parsed Lumberjack v2 frame.
#[derive(Debug)]
pub enum Frame {
    /// Window size declaration from client.
    Window { size: u32 },

    /// JSON data frame with sequence number.
    JsonData { sequence: u32, payload: Bytes },

    /// Compressed frame containing inner frames.
    Compressed { data: Vec<u8> },
}

// ---------------------------------------------------------------------------
// Async frame reading (from TCP stream)
// ---------------------------------------------------------------------------

/// Read a single frame from an async stream.
///
/// Returns `Ok(None)` on clean EOF (connection closed).
/// Returns `Err` on protocol violations or I/O errors.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<Frame>> {
    read_frame_held(reader, |_| true).await
}

/// [`read_frame`], telling `held` how many body bytes are buffered and failing
/// as out of memory once `held` says they do not fit.
pub(super) async fn read_frame_held<R: AsyncRead + Unpin>(
    reader: &mut R,
    held: impl FnMut(usize) -> bool,
) -> Result<Option<Frame>> {
    // Read 2-byte header: version + frame type
    let mut header = [0u8; 2];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(Error::Io(e)),
    }

    let version = header[0];
    let frame_type = header[1];

    if version != PROTOCOL_VERSION {
        return Err(Error::Validation(format!(
            "lumberjack: unsupported protocol version 0x{version:02x}, expected 0x{PROTOCOL_VERSION:02x}"
        )));
    }

    match frame_type {
        FRAME_WINDOW => read_window_frame(reader).await.map(Some),
        FRAME_JSON_DATA => read_json_data_frame(reader, held).await.map(Some),
        FRAME_COMPRESSED => read_compressed_frame(reader, held).await.map(Some),
        _ => Err(Error::Validation(format!(
            "lumberjack: unknown frame type 0x{frame_type:02x}"
        ))),
    }
}

/// Read a window frame payload: 4-byte BE u32 window size.
async fn read_window_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Frame> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf).await?;
    let size = u32::from_be_bytes(buf);

    if size > MAX_WINDOW_SIZE {
        return Err(Error::Validation(format!(
            "lumberjack: window size {size} exceeds maximum {MAX_WINDOW_SIZE}"
        )));
    }

    Ok(Frame::Window { size })
}

/// Read a JSON data frame: 4-byte seq + 4-byte len + JSON payload.
async fn read_json_data_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    held: impl FnMut(usize) -> bool,
) -> Result<Frame> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf).await?;

    let sequence = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let payload_len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);

    if payload_len > MAX_PAYLOAD_SIZE {
        return Err(Error::Validation(format!(
            "lumberjack: JSON payload size {payload_len} exceeds maximum {MAX_PAYLOAD_SIZE}"
        )));
    }

    let payload = read_declared(reader, payload_len, held).await?;

    Ok(Frame::JsonData {
        sequence,
        payload: Bytes::from(payload),
    })
}

/// The first allocation for a frame body, so a declared length costs memory
/// only as its bytes arrive.
const READ_CHUNK: usize = 64 * 1024;

/// Read the `len` bytes a frame header declared, growing the buffer as they
/// arrive and never past `len`, because the event keeps the buffer.
async fn read_declared<R: AsyncRead + Unpin>(
    reader: &mut R,
    len: u32,
    mut held: impl FnMut(usize) -> bool,
) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity((len as usize).min(READ_CHUNK));
    let mut body = (&mut *reader).take(u64::from(len));
    while buf.len() < len as usize {
        if buf.len() == buf.capacity() {
            buf.reserve_exact(buf.len().min(len as usize - buf.len()));
        }
        if body.read_buf(&mut buf).await? == 0 {
            break;
        }
        if !held(buf.len()) {
            return Err(std::io::ErrorKind::OutOfMemory.into());
        }
    }
    whole(buf, len)
}

/// [`read_declared`] from a decompressed block, for a caller that has room for
/// all of `len`.
fn read_declared_sync<R: std::io::Read>(reader: &mut R, len: u32) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    buf.try_reserve_exact(len as usize)
        .map_err(|_| std::io::ErrorKind::OutOfMemory)?;
    std::io::Read::read_to_end(&mut std::io::Read::take(reader, u64::from(len)), &mut buf)?;
    whole(buf, len)
}

/// `buf` when it holds all `len` bytes, else the end of stream it stopped at.
fn whole(buf: Vec<u8>, len: u32) -> std::io::Result<Vec<u8>> {
    if buf.len() < len as usize {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok(buf)
}

/// Read a compressed frame: 4-byte len + zlib-compressed data.
async fn read_compressed_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    held: impl FnMut(usize) -> bool,
) -> Result<Frame> {
    let mut buf = [0u8; 4];
    reader.read_exact(&mut buf).await?;
    let compressed_len = u32::from_be_bytes(buf);

    if compressed_len > MAX_COMPRESSED_SIZE {
        return Err(Error::Validation(format!(
            "lumberjack: compressed frame size {compressed_len} exceeds maximum {MAX_COMPRESSED_SIZE}"
        )));
    }

    let data = read_declared(reader, compressed_len, held).await?;

    Ok(Frame::Compressed { data })
}

// ---------------------------------------------------------------------------
// Synchronous frame parsing (for decompressed buffers)
// ---------------------------------------------------------------------------

/// Parse all frames from a decompressed buffer.
///
/// The buffer must contain only complete frames (no partial frames allowed
/// per protocol spec).
#[cfg(test)]
fn parse_frames_from_buf(buf: &[u8]) -> Result<Vec<Frame>> {
    let mut cursor = std::io::Cursor::new(buf);
    std::iter::from_fn(|| parse_frame_sync(&mut cursor).transpose()).collect()
}

/// Parse one frame synchronously, `None` at a clean end between frames.
#[cfg(test)]
fn parse_frame_sync<R: std::io::Read>(reader: &mut R) -> Result<Option<Frame>> {
    let head = parse_head(reader)?;
    head.map(|head| parse_body(reader, head)).transpose()
}

/// A frame of a decompressed block, as far as its body.
#[derive(Clone, Copy)]
enum Head {
    Window { size: u32 },
    JsonData { sequence: u32, length: u32 },
}

/// Read the rest of the frame `head` begins.
fn parse_body<R: std::io::Read>(reader: &mut R, head: Head) -> Result<Frame> {
    match head {
        Head::Window { size } => Ok(Frame::Window { size }),
        Head::JsonData { sequence, length } => {
            let payload = read_declared_sync(reader, length).map_err(|e| {
                Error::Validation(format!("lumberjack: truncated JSON payload: {e}"))
            })?;
            Ok(Frame::JsonData {
                sequence,
                payload: Bytes::from(payload),
            })
        }
    }
}

/// Parse a frame up to its body, `None` at a clean end between frames.
///
/// Uses `std::io::Read` explicitly to avoid ambiguity with `AsyncReadExt`.
fn parse_head<R: std::io::Read>(reader: &mut R) -> Result<Option<Head>> {
    use std::io::Read;

    let mut header = [0u8; 2];
    let read = Read::read(reader, &mut header[..1])
        .map_err(|e| Error::Validation(format!("lumberjack: compressed block unreadable: {e}")))?;
    if read == 0 {
        return Ok(None);
    }
    Read::read_exact(reader, &mut header[1..]).map_err(|e| {
        Error::Validation(format!(
            "lumberjack: truncated frame in compressed block: {e}"
        ))
    })?;

    let version = header[0];
    let frame_type = header[1];

    if version != PROTOCOL_VERSION {
        return Err(Error::Validation(format!(
            "lumberjack: unsupported version 0x{version:02x} in compressed block"
        )));
    }

    match frame_type {
        FRAME_WINDOW => {
            let mut buf = [0u8; 4];
            Read::read_exact(reader, &mut buf).map_err(|e| {
                Error::Validation(format!("lumberjack: truncated window frame: {e}"))
            })?;
            let size = u32::from_be_bytes(buf);
            if size > MAX_WINDOW_SIZE {
                return Err(Error::Validation(format!(
                    "lumberjack: window size {size} exceeds maximum {MAX_WINDOW_SIZE}"
                )));
            }
            Ok(Some(Head::Window { size }))
        }
        FRAME_JSON_DATA => {
            let mut buf = [0u8; 8];
            Read::read_exact(reader, &mut buf).map_err(|e| {
                Error::Validation(format!("lumberjack: truncated JSON data frame: {e}"))
            })?;
            let sequence = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
            let length = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);

            if length > MAX_PAYLOAD_SIZE {
                return Err(Error::Validation(format!(
                    "lumberjack: JSON payload size {length} exceeds maximum {MAX_PAYLOAD_SIZE}"
                )));
            }

            Ok(Some(Head::JsonData { sequence, length }))
        }
        _ => Err(Error::Validation(format!(
            "lumberjack: unexpected frame type 0x{frame_type:02x} in compressed block"
        ))),
    }
}

// ---------------------------------------------------------------------------
// ACK encoding
// ---------------------------------------------------------------------------

/// Encode an ACK frame: version(1) + type(1) + sequence(4) = 6 bytes.
pub fn encode_ack(sequence: u32) -> [u8; 6] {
    let mut buf = [0u8; 6];
    buf[0] = PROTOCOL_VERSION;
    buf[1] = FRAME_ACK;
    buf[2..6].copy_from_slice(&sequence.to_be_bytes());
    buf
}

// ---------------------------------------------------------------------------
// Decompression
// ---------------------------------------------------------------------------

/// The inner frames of a zlib-compressed frame, decompressed one at a time.
///
/// Nothing beyond the frame being parsed is held, so a block that expands to
/// the 64 MiB cap costs one inner frame of memory, not all of it.
pub struct CompressedFrames<'a> {
    decoder: std::io::Take<flate2::read::ZlibDecoder<&'a [u8]>>,
    /// The next frame, read as far as its body.
    head: Option<Result<Head>>,
    done: bool,
}

impl<'a> CompressedFrames<'a> {
    /// The frames `compressed` holds.
    pub fn new(compressed: &'a [u8]) -> Self {
        use std::io::Read;

        Self {
            decoder: flate2::read::ZlibDecoder::new(compressed).take(MAX_DECOMPRESSED_SIZE),
            head: None,
            done: false,
        }
    }

    /// The bytes the next frame allocates for its body, to find room for before
    /// it is read. Zero for one with no body or that can't be read, and at the
    /// end.
    pub(super) fn declared(&mut self) -> usize {
        if self.head.is_none() && !self.done {
            self.head = self.read_head();
        }
        match self.head {
            Some(Ok(Head::JsonData { length, .. })) => length as usize,
            _ => 0,
        }
    }

    fn read_head(&mut self) -> Option<Result<Head>> {
        match parse_head(&mut self.decoder) {
            // A block cut at the limit would read as a clean end and drop the rest.
            Ok(None) if self.decoder.limit() == 0 => Some(Err(Error::Validation(format!(
                "lumberjack: compressed block expands past {MAX_DECOMPRESSED_SIZE} bytes"
            )))),
            parsed => parsed.transpose(),
        }
    }
}

impl Iterator for CompressedFrames<'_> {
    type Item = Result<Frame>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let head = match self.head.take() {
            Some(head) => head,
            None => self.read_head()?,
        };
        let parsed = head.and_then(|head| parse_body(&mut self.decoder, head));
        self.done = parsed.is_err();
        Some(parsed)
    }
}

/// Decompress a zlib-compressed frame and parse every inner frame.
#[cfg(test)]
fn decompress_and_parse(compressed: &[u8]) -> Result<Vec<Frame>> {
    CompressedFrames::new(compressed).collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use std::io::Cursor;

    use super::*;

    /// An event keeps the buffer it was read into, so the buffer is no larger
    /// than the event.
    #[tokio::test]
    async fn a_body_is_read_into_a_buffer_of_its_own_size() {
        for len in [0, 1, 7, READ_CHUNK - 1, READ_CHUNK, 5 * READ_CHUNK + 3] {
            let sent = vec![b'x'; len + 10];
            let declared = u32::try_from(len).unwrap();
            let read = read_declared(&mut sent.as_slice(), declared, |_| true)
                .await
                .unwrap();
            assert_eq!((read.len(), read.capacity()), (len, len));

            let read = read_declared_sync(&mut sent.as_slice(), declared).unwrap();
            assert_eq!((read.len(), read.capacity()), (len, len));
        }
        let cut = read_declared(&mut [b'x'; 5].as_slice(), 7, |_| true).await;
        assert_eq!(cut.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
    }

    /// Build a window frame: version + 'W' + 4-byte BE size.
    fn build_window_frame(size: u32) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, FRAME_WINDOW];
        buf.extend_from_slice(&size.to_be_bytes());
        buf
    }

    /// Build a JSON data frame: version + 'J' + 4-byte seq + 4-byte len + payload.
    fn build_json_data_frame(sequence: u32, payload: &[u8]) -> Vec<u8> {
        let mut buf = vec![PROTOCOL_VERSION, FRAME_JSON_DATA];
        buf.extend_from_slice(&sequence.to_be_bytes());
        buf.extend_from_slice(
            &u32::try_from(payload.len())
                .unwrap_or(u32::MAX)
                .to_be_bytes(),
        );
        buf.extend_from_slice(payload);
        buf
    }

    /// Build a compressed frame: version + 'C' + 4-byte len + zlib data.
    fn build_compressed_frame(inner_frames: &[u8]) -> Vec<u8> {
        use flate2::write::ZlibEncoder;
        use std::io::Write;

        let mut encoder = ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(inner_frames).unwrap();
        let compressed = encoder.finish().unwrap();

        let mut buf = vec![PROTOCOL_VERSION, FRAME_COMPRESSED];
        buf.extend_from_slice(
            &u32::try_from(compressed.len())
                .unwrap_or(u32::MAX)
                .to_be_bytes(),
        );
        buf.extend_from_slice(&compressed);
        buf
    }

    #[tokio::test]
    async fn test_parse_window_frame() {
        let data = build_window_frame(50);
        let mut cursor = Cursor::new(data.as_slice());
        let frame = read_frame(&mut cursor).await.unwrap().unwrap();
        match frame {
            Frame::Window { size } => assert_eq!(size, 50),
            _ => panic!("expected Window frame"),
        }
    }

    #[tokio::test]
    async fn test_parse_json_data_frame() {
        let json = br#"{"message":"hello"}"#;
        let data = build_json_data_frame(1, json);
        let mut cursor = Cursor::new(data.as_slice());
        let frame = read_frame(&mut cursor).await.unwrap().unwrap();
        match frame {
            Frame::JsonData { sequence, payload } => {
                assert_eq!(sequence, 1);
                assert_eq!(payload.as_ref(), json);
            }
            _ => panic!("expected JsonData frame"),
        }
    }

    #[tokio::test]
    async fn test_parse_compressed_frame() {
        let json = br#"{"key":"val"}"#;
        let inner = build_json_data_frame(1, json);
        let data = build_compressed_frame(&inner);

        let mut cursor = Cursor::new(data.as_slice());
        let frame = read_frame(&mut cursor).await.unwrap().unwrap();
        match frame {
            Frame::Compressed { data } => {
                let frames = decompress_and_parse(&data).unwrap();
                assert_eq!(frames.len(), 1);
                match &frames[0] {
                    Frame::JsonData { sequence, payload } => {
                        assert_eq!(*sequence, 1);
                        assert_eq!(payload.as_ref(), json);
                    }
                    _ => panic!("expected JsonData in compressed"),
                }
            }
            _ => panic!("expected Compressed frame"),
        }
    }

    #[test]
    fn test_encode_ack() {
        let ack = encode_ack(42);
        assert_eq!(ack[0], PROTOCOL_VERSION);
        assert_eq!(ack[1], FRAME_ACK);
        assert_eq!(u32::from_be_bytes([ack[2], ack[3], ack[4], ack[5]]), 42);
    }

    #[test]
    fn test_encode_ack_roundtrip() {
        for seq in [0, 1, 255, 65535, u32::MAX] {
            let ack = encode_ack(seq);
            assert_eq!(ack[0], PROTOCOL_VERSION);
            assert_eq!(ack[1], FRAME_ACK);
            let decoded = u32::from_be_bytes([ack[2], ack[3], ack[4], ack[5]]);
            assert_eq!(decoded, seq);
        }
    }

    #[tokio::test]
    async fn test_reject_invalid_version() {
        let data = vec![0x01, FRAME_WINDOW, 0, 0, 0, 10];
        let mut cursor = Cursor::new(data.as_slice());
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("unsupported protocol version")
        );
    }

    #[tokio::test]
    async fn test_reject_unknown_frame_type() {
        let data = vec![PROTOCOL_VERSION, 0xFF, 0, 0, 0, 10];
        let mut cursor = Cursor::new(data.as_slice());
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("unknown frame type")
        );
    }

    #[tokio::test]
    async fn test_eof_returns_none() {
        let data: Vec<u8> = vec![];
        let mut cursor = Cursor::new(data.as_slice());
        let result = read_frame(&mut cursor).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn test_reject_oversized_window() {
        let data = build_window_frame(MAX_WINDOW_SIZE + 1);
        let mut cursor = Cursor::new(data.as_slice());
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("exceeds maximum"));
    }

    #[tokio::test]
    async fn test_reject_oversized_payload() {
        // Build header with payload size exceeding limit (don't need actual payload bytes)
        let mut data = vec![PROTOCOL_VERSION, FRAME_JSON_DATA];
        data.extend_from_slice(&1u32.to_be_bytes()); // sequence
        data.extend_from_slice(&(MAX_PAYLOAD_SIZE + 1).to_be_bytes()); // oversized len
        let mut cursor = Cursor::new(data.as_slice());
        let result = read_frame(&mut cursor).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("exceeds maximum"));
    }

    /// A header declaring the largest frame, followed by fewer bytes than it
    /// declared, is a truncated frame on the wire and inside a compressed block.
    #[tokio::test]
    async fn a_frame_shorter_than_its_header_declares_is_refused() {
        let mut short = vec![PROTOCOL_VERSION, FRAME_JSON_DATA];
        short.extend_from_slice(&1u32.to_be_bytes());
        short.extend_from_slice(&MAX_PAYLOAD_SIZE.to_be_bytes());
        short.extend_from_slice(b"{}");
        let mut cursor = Cursor::new(short.as_slice());
        let wire = read_frame(&mut cursor).await;
        assert!(
            matches!(wire, Err(Error::Io(ref e)) if e.kind() == std::io::ErrorKind::UnexpectedEof),
            "{wire:?}"
        );

        let block = parse_frames_from_buf(&short);
        assert!(
            block
                .as_ref()
                .is_err_and(|e| e.to_string().contains("truncated JSON payload")),
            "{block:?}"
        );

        let mut compressed = vec![PROTOCOL_VERSION, FRAME_COMPRESSED];
        compressed.extend_from_slice(&MAX_COMPRESSED_SIZE.to_be_bytes());
        compressed.extend_from_slice(&[0; 16]);
        let mut cursor = Cursor::new(compressed.as_slice());
        assert!(read_frame(&mut cursor).await.is_err());
    }

    #[tokio::test]
    async fn test_multiple_frames_in_sequence() {
        let mut data = Vec::new();
        data.extend_from_slice(&build_window_frame(3));
        data.extend_from_slice(&build_json_data_frame(1, b"{}"));
        data.extend_from_slice(&build_json_data_frame(2, b"{}"));
        data.extend_from_slice(&build_json_data_frame(3, b"{}"));

        let mut cursor = Cursor::new(data.as_slice());

        // Window
        let frame = read_frame(&mut cursor).await.unwrap().unwrap();
        assert!(matches!(frame, Frame::Window { size: 3 }));

        // 3 JSON frames
        for seq in 1..=3 {
            let frame = read_frame(&mut cursor).await.unwrap().unwrap();
            match frame {
                Frame::JsonData { sequence, .. } => assert_eq!(sequence, seq),
                _ => panic!("expected JsonData"),
            }
        }

        // EOF
        assert!(read_frame(&mut cursor).await.unwrap().is_none());
    }

    #[test]
    fn test_parse_frames_from_buf() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&build_json_data_frame(1, b"{\"a\":1}"));
        buf.extend_from_slice(&build_json_data_frame(2, b"{\"b\":2}"));

        let frames = parse_frames_from_buf(&buf).unwrap();
        assert_eq!(frames.len(), 2);

        match &frames[0] {
            Frame::JsonData { sequence, .. } => assert_eq!(*sequence, 1),
            _ => panic!("expected JsonData"),
        }
        match &frames[1] {
            Frame::JsonData { sequence, .. } => assert_eq!(*sequence, 2),
            _ => panic!("expected JsonData"),
        }
    }

    #[test]
    fn test_compressed_multiple_inner_frames() {
        use flate2::write::ZlibEncoder;
        use std::io::Write;

        let mut inner = Vec::new();
        inner.extend_from_slice(&build_json_data_frame(1, b"{\"x\":1}"));
        inner.extend_from_slice(&build_json_data_frame(2, b"{\"y\":2}"));
        inner.extend_from_slice(&build_json_data_frame(3, b"{\"z\":3}"));

        // Compress the inner frames
        let mut encoder = ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&inner).unwrap();
        let compressed = encoder.finish().unwrap();

        let frames = decompress_and_parse(&compressed).unwrap();
        assert_eq!(frames.len(), 3);
    }

    fn zlib(data: &[u8]) -> Vec<u8> {
        use std::io::Write;

        let mut encoder = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::best());
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    /// A small block that expands to the limit is read one inner frame at a
    /// time, so taking its first frame decompresses about one frame, and a
    /// block that would expand past the limit fails instead of being cut short.
    #[test]
    fn a_compressed_block_is_decompressed_one_frame_at_a_time() {
        let event = |seq| build_json_data_frame(seq, &vec![b' '; 16 * 1024 * 1024 - 64]);
        let inner: Vec<u8> = (1..=4).flat_map(event).collect();
        let bomb = zlib(&inner);
        assert!(bomb.len() < 100 * 1024, "{} bytes", bomb.len());

        let mut frames = CompressedFrames::new(&bomb);
        assert!(matches!(
            frames.next(),
            Some(Ok(Frame::JsonData { sequence: 1, .. }))
        ));
        let out = frames.decoder.get_ref().total_out();
        assert!(
            out < 17 * 1024 * 1024,
            "decompressed {out} bytes for one frame"
        );
        assert_eq!(frames.count(), 3);

        let past: Vec<u8> = (1..=5).flat_map(event).collect();
        let results: Vec<Result<Frame>> = CompressedFrames::new(&zlib(&past)).collect();
        assert_eq!(results.len(), 5, "four frames, then the refusal");
        assert!(results[..4].iter().all(Result::is_ok));
        assert!(results[4].is_err());
    }
}
