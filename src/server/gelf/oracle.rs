// Project:   dfe-receiver
// File:      src/server/gelf/oracle.rs
// Purpose:   The pre-swap GELF framer, kept as the equivalence tests' oracle
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The pre-swap oracle: the hand-written NUL framer the listener used before grippo's.

use std::io;

use bytes::{Buf, Bytes, BytesMut};
use tokio_util::codec::Decoder;

pub(super) struct GelfFrameDecoder {
    max_length: usize,
    discarding: bool,
    discarded: u64,
    scanned: usize,
}

impl GelfFrameDecoder {
    pub(super) fn new(max_length: usize) -> Self {
        Self {
            max_length,
            discarding: false,
            discarded: 0,
            scanned: 0,
        }
    }

    pub(super) fn take_discarded(&mut self) -> u64 {
        std::mem::take(&mut self.discarded)
    }

    pub(super) fn mid_frame(&self) -> bool {
        self.discarding
    }
}

impl Decoder for GelfFrameDecoder {
    type Item = Bytes;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        loop {
            if self.discarding {
                let Some(null_pos) = memchr::memchr(b'\0', src) else {
                    src.clear();
                    return Ok(None);
                };
                src.advance(null_pos + 1);
                self.discarding = false;
            }

            let from = self.scanned.min(src.len());
            let found = memchr::memchr(b'\0', &src[from..]).map(|at| from + at);
            self.scanned = 0;
            match found {
                Some(0) => src.advance(1),
                Some(null_pos) if null_pos <= self.max_length => {
                    let frame = src.split_to(null_pos + 1).freeze();
                    return Ok(Some(frame.slice(..null_pos)));
                }
                Some(null_pos) => {
                    self.discarded += 1;
                    src.advance(null_pos + 1);
                }
                None if src.len() > self.max_length => {
                    self.discarded += 1;
                    src.clear();
                    self.discarding = true;
                    return Ok(None);
                }
                None => {
                    self.scanned = src.len();
                    return Ok(None);
                }
            }
        }
    }
}
