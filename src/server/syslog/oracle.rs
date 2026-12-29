// Project:   dfe-receiver
// File:      src/server/syslog/oracle.rs
// Purpose:   The pre-swap syslog framer, kept as the equivalence tests' oracle
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The pre-swap oracle: the hand-written RFC 6587 framer the listener used
//! before grippo's. One change: the bytes left at the end of the stream are
//! read as a count or a line before they are trimmed, as a line ended by an
//! LF is, so ` 11 <14>x` is a last line and not a partial count.

use std::io;

use bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::Decoder;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Start,
    /// Inside an oversize octet-counted message, with this many bytes left.
    Skip(usize),
    /// Inside an oversize line, up to its LF.
    Discard,
}

enum Opening {
    Counted { header: usize, count: usize },
    Undecided,
    Line,
}

pub(super) struct SyslogFrameDecoder {
    max_length: usize,
    max_frame: usize,
    state: State,
    discarded: u64,
}

impl SyslogFrameDecoder {
    pub(super) fn with_max_frame(max_length: usize, max_frame: usize) -> Self {
        Self {
            max_length,
            max_frame: max_frame.max(max_length),
            state: State::Start,
            discarded: 0,
        }
    }

    pub(super) fn take_discarded(&mut self) -> u64 {
        std::mem::take(&mut self.discarded)
    }

    pub(super) fn mid_frame(&self) -> bool {
        self.state != State::Start
    }

    fn opening(&self, src: &[u8]) -> Opening {
        if !matches!(src.first(), Some(b'1'..=b'9')) {
            return Opening::Line;
        }
        let mut count: usize = 0;
        for (i, &b) in src.iter().enumerate() {
            if b.is_ascii_digit() {
                count = match count
                    .checked_mul(10)
                    .and_then(|c| c.checked_add(usize::from(b - b'0')))
                {
                    Some(c) if c <= self.max_frame => c,
                    _ => return Opening::Line,
                };
                continue;
            }
            return match (b, src.get(i + 1)) {
                (b' ', Some(b'<')) => Opening::Counted {
                    header: i + 1,
                    count,
                },
                (b' ', None) => Opening::Undecided,
                _ => Opening::Line,
            };
        }
        Opening::Undecided
    }
}

impl Decoder for SyslogFrameDecoder {
    type Item = Bytes;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        loop {
            match self.state {
                State::Start => {}
                State::Skip(left) => {
                    let take = left.min(src.len());
                    src.advance(take);
                    if take < left {
                        self.state = State::Skip(left - take);
                        return Ok(None);
                    }
                    self.state = State::Start;
                }
                State::Discard => {
                    let Some(lf) = memchr::memchr(b'\n', src) else {
                        src.clear();
                        return Ok(None);
                    };
                    src.advance(lf + 1);
                    self.state = State::Start;
                }
            }

            let blank = src.iter().take_while(|&&b| b == b'\n').count();
            src.advance(blank);
            if src.is_empty() {
                return Ok(None);
            }

            match self.opening(src) {
                Opening::Counted { header, count } if count > self.max_length => {
                    self.discarded += 1;
                    src.advance(header);
                    self.state = State::Skip(count);
                    continue;
                }
                Opening::Counted { header, count } => {
                    let total = header + count;
                    if src.len() < total {
                        src.reserve(total - src.len());
                        return Ok(None);
                    }
                    let frame = src.split_to(total).freeze();
                    return Ok(Some(frame.slice(header..)));
                }
                Opening::Undecided => return Ok(None),
                Opening::Line => {}
            }

            match memchr::memchr(b'\n', src) {
                Some(lf) if lf <= self.max_length => {
                    let frame = src.split_to(lf + 1).freeze();
                    return Ok(Some(frame.slice(..lf)));
                }
                Some(lf) => {
                    self.discarded += 1;
                    src.advance(lf + 1);
                }
                None if src.len() > self.max_length => {
                    self.discarded += 1;
                    src.clear();
                    self.state = State::Discard;
                    return Ok(None);
                }
                None => return Ok(None),
            }
        }
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(frame) = self.decode(src)? {
            return Ok(Some(frame));
        }
        let rest = src.split();
        if self.state != State::Start || matches!(self.opening(&rest), Opening::Counted { .. }) {
            return Ok(None);
        }
        // An unfinished count past the limit is the one place this differs from
        // the decoder it copies, which handed it over.
        if rest.len() > self.max_length {
            self.discarded += 1;
            return Ok(None);
        }
        let rest = rest.trim_ascii();
        if rest.is_empty() {
            return Ok(None);
        }
        Ok(Some(Bytes::copy_from_slice(rest)))
    }
}
