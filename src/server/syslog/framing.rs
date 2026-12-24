// Project:   dfe-receiver
// File:      src/server/syslog/framing.rs
// Purpose:   RFC 6587 syslog TCP framing codec
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Syslog TCP framing codec (RFC 6587).
//!
//! Each frame is either octet-counted (`<count> <message>`) or one LF-terminated
//! line. A frame is octet-counted only when it opens with a count, ONE space and
//! the `<` of a PRI, so a line that happens to open with digits, like
//! `2026 Oct 11 ...`, is read as a line and does not swallow the bytes after it.
//!
//! A message over the size limit costs that message and never the connection:
//! an octet-counted one is skipped by its count, a line up to its LF. Each is
//! counted for [`SyslogFrameDecoder::take_discarded`]. A count above the frame
//! limit is not trusted as a count, and that frame is read as a line.
//!
//! A frame is its bytes: the encoding is the caller's to check, so a line that
//! is not UTF-8 costs that line and not the connection.

use std::io;

use bytes::{Bytes, BytesMut};
use scalo::grippo::framing::{CarriageReturns, StreamConfig, StreamSplit};
use tokio_util::codec::Decoder;

use crate::server::frame_scan::FrameScan;

/// Default maximum syslog message size (64 KiB).
pub const DEFAULT_MAX_LENGTH: usize = 64 * 1024;

/// Default largest octet count trusted as one (256 KiB).
pub const DEFAULT_MAX_FRAME: usize = 256 * 1024;

/// Syslog TCP framing decoder: grippo's octet-counted stream scanner as a codec.
pub struct SyslogFrameDecoder {
    frames: FrameScan,
    cut: u64,
}

impl SyslogFrameDecoder {
    /// A decoder taking messages up to `max_length` bytes, with counts trusted
    /// up to [`DEFAULT_MAX_FRAME`].
    pub fn new(max_length: usize) -> Self {
        Self::with_max_frame(max_length, DEFAULT_MAX_FRAME)
    }

    /// A decoder taking messages up to `max_length` bytes, with counts trusted
    /// up to `max_frame`, raised to `max_length` when below it.
    pub fn with_max_frame(max_length: usize, max_frame: usize) -> Self {
        let mut config = StreamConfig::default();
        config.split = StreamSplit::OctetCounted;
        config.max_bytes = max_length;
        config.max_frame_bytes = max_frame;
        // A frame is its bytes: the parser deals with a `\r` and a leading byte order mark.
        config.carriage_returns = CarriageReturns::Keep;
        config.strip_bom = false;
        Self {
            cut: 0,
            frames: FrameScan::new(&config),
        }
    }

    /// Partial frames given up at the end of the stream since the last call.
    pub(crate) fn take_cut(&mut self) -> u64 {
        std::mem::take(&mut self.cut)
    }

    /// Messages discarded for their size since the last call.
    pub fn take_discarded(&mut self) -> u64 {
        self.frames.take_discarded()
    }
}

impl crate::server::frame_clock::Framing for SyslogFrameDecoder {
    fn mid_frame(&self) -> bool {
        self.frames.discarding()
    }
}

impl Default for SyslogFrameDecoder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_LENGTH)
    }
}

impl Decoder for SyslogFrameDecoder {
    type Item = Bytes;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        Ok(self.frames.next(src, false))
    }

    /// A sender that closes after a last line with no newline still sent that
    /// line, trimmed, so it is the final frame. A partial octet-counted frame is not.
    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(frame) = self.frames.next(src, false) {
            return Ok(Some(frame));
        }
        let part = !src.trim_ascii().is_empty() && !self.frames.discarding();
        while let Some(last) = self.frames.next(src, true) {
            let trimmed = last.trim_ascii();
            if !trimmed.is_empty() {
                return Ok(Some(last.slice_ref(trimmed)));
            }
        }
        // Bytes left where no frame could be read from them are given up.
        self.cut += u64::from(part && src.is_empty());
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::server::frame_clock::Framing;
    use crate::server::frame_scan::equivalence::{Read, chunks, read};
    use crate::server::syslog::oracle;

    fn read_new(max: usize, max_frame: usize, reads: &[&[u8]]) -> Read {
        read(
            SyslogFrameDecoder::with_max_frame(max, max_frame),
            reads,
            SyslogFrameDecoder::take_discarded,
            SyslogFrameDecoder::mid_frame,
        )
    }

    fn read_old(max: usize, max_frame: usize, reads: &[&[u8]]) -> Read {
        read(
            oracle::SyslogFrameDecoder::with_max_frame(max, max_frame),
            reads,
            oracle::SyslogFrameDecoder::take_discarded,
            oracle::SyslogFrameDecoder::mid_frame,
        )
    }

    /// Every frame `data` holds, fed `chunk` bytes at a time and read to the
    /// end of the stream when `eof`, with the count of messages discarded.
    fn decode_chunked(
        decoder: &mut SyslogFrameDecoder,
        data: &[u8],
        chunk: usize,
        eof: bool,
    ) -> (Vec<Bytes>, u64) {
        let mut buf = BytesMut::new();
        let mut frames = Vec::new();
        for piece in data.chunks(chunk.max(1)) {
            buf.extend_from_slice(piece);
            while let Some(frame) = decoder.decode(&mut buf).unwrap() {
                frames.push(frame);
            }
        }
        if eof && let Some(last) = decoder.decode_eof(&mut buf).unwrap() {
            frames.push(last);
        }
        (frames, decoder.take_discarded())
    }

    /// The bytes sent, whether the stream then ends, the frames expected and
    /// how many messages are discarded for their size.
    struct Case {
        name: &'static str,
        data: Vec<u8>,
        eof: bool,
        frames: &'static [&'static [u8]],
        discarded: u64,
    }

    fn case(
        name: &'static str,
        data: impl Into<Vec<u8>>,
        eof: bool,
        frames: &'static [&'static [u8]],
        discarded: u64,
    ) -> Case {
        Case {
            name,
            data: data.into(),
            eof,
            frames,
            discarded,
        }
    }

    /// The default limits, except where a case sets its own.
    #[allow(clippy::too_many_lines, reason = "one table of cases")]
    fn cases() -> Vec<Case> {
        let big_octet = format!("70000 <14>{}", "a".repeat(70_000 - 4));
        let big_line = format!("<14>{}\n", "b".repeat(70_000));
        vec![
            case("lf", *b"<14>hello world\n", false, &[b"<14>hello world"], 0),
            case("octet", *b"11 <14>hello w", false, &[b"<14>hello w"], 0),
            case(
                "octet_pair",
                *b"11 <14>msg one11 <14>msg two",
                false,
                &[b"<14>msg one", b"<14>msg two"],
                0,
            ),
            case(
                "blank_lines",
                *b"\n\n<14>hello\n\n",
                false,
                &[b"<14>hello"],
                0,
            ),
            // A frame is its bytes: an invalid UTF-8 neighbour costs nothing.
            case(
                "lf_not_utf8",
                *b"<14>caf\xe9\n<14>next\n",
                false,
                &[b"<14>caf\xe9", b"<14>next"],
                0,
            ),
            case(
                "octet_not_utf8",
                *b"9 <14>caf\xe9!9 <14>next1",
                false,
                &[b"<14>caf\xe9!", b"<14>next1"],
                0,
            ),
            // Digits that open a line are not a count.
            case(
                "line_opens_with_a_year",
                *b"2026 Oct 11 22:14:15 host app: no PRI\n<14>next\n",
                false,
                &[b"2026 Oct 11 22:14:15 host app: no PRI", b"<14>next"],
                0,
            ),
            case(
                "line_opens_with_a_sequence_number",
                *b"123456: Mar  1 18:46:11.407: %SYS-5-CONFIG_I\n<14>next\n",
                false,
                &[b"123456: Mar  1 18:46:11.407: %SYS-5-CONFIG_I", b"<14>next"],
                0,
            ),
            case(
                "digits_space_no_pri",
                *b"11 hello world\n<14>x\n",
                false,
                &[b"11 hello world", b"<14>x"],
                0,
            ),
            case(
                "digits_two_spaces",
                *b"11  <14>hello\n",
                false,
                &[b"11  <14>hello"],
                0,
            ),
            case("zero_count", *b"0 <14>x\n", false, &[b"0 <14>x"], 0),
            // Oversize messages cost themselves and nothing after them.
            case(
                "oversize_octet_is_skipped",
                format!("{big_octet}11 <14>hello w"),
                false,
                &[b"<14>hello w"],
                1,
            ),
            case(
                "oversize_line_is_skipped",
                format!("{big_line}<14>ok\n"),
                false,
                &[b"<14>ok"],
                1,
            ),
            case(
                "two_oversize_lines",
                format!("{big_line}{big_line}<14>ok\n"),
                false,
                &[b"<14>ok"],
                2,
            ),
            // An oversize message is counted once it passes the limit, before its end arrives.
            case(
                "oversize_line_still_arriving",
                format!("<14>{}", "d".repeat(70_000)),
                false,
                &[],
                1,
            ),
            case(
                "oversize_octet_still_arriving",
                format!("<14>one\n70000 <14>{}", "e".repeat(66_000)),
                false,
                &[b"<14>one"],
                1,
            ),
            // A count past the frame limit is read as a line.
            case(
                "untrusted_count_is_a_line",
                *b"9999999 <14>hello\n<14>next\n",
                false,
                &[b"9999999 <14>hello", b"<14>next"],
                0,
            ),
            case(
                "overflowing_count_is_a_line",
                *b"99999999999999999999999 <14>x\n",
                false,
                &[b"99999999999999999999999 <14>x"],
                0,
            ),
            // At the end of the stream a last line with no LF is a frame, and a
            // partial octet-counted frame is not.
            case(
                "last_line_no_lf",
                *b"<14>one\n<14>last",
                true,
                &[b"<14>one", b"<14>last"],
                0,
            ),
            case(
                "last_line_no_pri",
                *b"2026-10-31T10:00:00Z host app: no PRI",
                true,
                &[b"2026-10-31T10:00:00Z host app: no PRI"],
                0,
            ),
            case(
                "partial_octet_at_eof",
                *b"<14>one\n20 <14>cut",
                true,
                &[b"<14>one"],
                0,
            ),
            case(
                "trailing_whitespace_at_eof",
                *b"<14>one\n\n \t",
                true,
                &[b"<14>one"],
                0,
            ),
            case(
                "lone_number_at_eof",
                *b"<14>one\n2026",
                true,
                &[b"<14>one", b"2026"],
                0,
            ),
            // A count after white space opens a line, at the end of the stream too.
            case(
                "space_then_count_at_eof",
                *b"<14>one\n 11 <14>x",
                true,
                &[b"<14>one", b"11 <14>x"],
                0,
            ),
            case(
                "oversize_line_cut_by_eof",
                format!("<14>{}", "c".repeat(70_000)),
                true,
                &[],
                1,
            ),
        ]
    }

    /// Each case decodes the same whether its bytes arrive at once, in small
    /// pieces or one at a time, and as the pre-swap decoder read it.
    #[test]
    fn frames_survive_oversize_neighbours_digit_led_lines_and_split_reads() {
        let mut failures = Vec::new();
        for c in cases() {
            for chunk in [c.data.len(), 7, 1] {
                let mut decoder = SyslogFrameDecoder::default();
                let (frames, discarded) = decode_chunked(&mut decoder, &c.data, chunk, c.eof);
                let frames: Vec<&[u8]> = frames.iter().map(|f| &f[..]).collect();
                if frames != c.frames || discarded != c.discarded {
                    failures.push(format!(
                        "{} (chunk {chunk}): got {} frames {:?}, discarded {discarded}",
                        c.name,
                        frames.len(),
                        frames
                            .iter()
                            .map(|f| String::from_utf8_lossy(&f[..f.len().min(40)]))
                            .collect::<Vec<_>>(),
                    ));
                }
                let reads: Vec<&[u8]> = c.data.chunks(chunk.max(1)).collect();
                if read_new(DEFAULT_MAX_LENGTH, DEFAULT_MAX_FRAME, &reads)
                    != read_old(DEFAULT_MAX_LENGTH, DEFAULT_MAX_FRAME, &reads)
                {
                    failures.push(format!(
                        "{} (chunk {chunk}): differs from the pre-swap decoder",
                        c.name
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "\n{}", failures.join("\n"));
    }

    /// The frame limit is never below the message limit, so every count a
    /// message may carry is trusted.
    #[test]
    fn frame_limit_is_raised_to_the_message_limit() {
        let mut decoder = SyslogFrameDecoder::with_max_frame(100, 10);
        let msg = format!("<14>{}", "x".repeat(96));
        let data = format!("100 {msg}");
        let (frames, discarded) = decode_chunked(&mut decoder, data.as_bytes(), 3, false);
        assert_eq!(frames, vec![Bytes::from(msg)]);
        assert_eq!(discarded, 0);
    }

    #[test]
    fn test_empty_input() {
        let mut decoder = SyslogFrameDecoder::default();
        let mut buf = BytesMut::new();
        assert!(decoder.decode(&mut buf).unwrap().is_none());
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(20_000))]

        /// Any stream, cut into reads anywhere, gives the pre-swap decoder's
        /// messages, discard counts, held state and end of stream after every read.
        #[test]
        fn every_stream_reads_as_the_pre_swap_decoder_read_it(
            tokens in proptest::collection::vec(
                proptest::sample::select(vec![
                    &b"\n"[..], b" ", b"\t", b"\r", b"<", b"0", b"1", b"2", b"3", b"9", b"a",
                    b"\xe9", b"\xef\xbb\xbf",
                ]),
                0..48,
            ),
            cuts in proptest::collection::vec(0usize..64, 0..8),
            max in 1usize..12,
            max_frame in 1usize..16,
        ) {
            let data: Vec<u8> = tokens.concat();
            let reads = chunks(&data, cuts);
            proptest::prop_assert_eq!(
                read_new(max, max_frame, &reads),
                read_old(max, max_frame, &reads)
            );
        }
    }
}
