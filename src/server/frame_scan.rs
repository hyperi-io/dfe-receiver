// Project:   dfe-receiver
// File:      src/server/frame_scan.rs
// Purpose:   grippo's stream scanner over a codec's read buffer
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The records grippo's [`Scanner`] finds in a codec's read buffer, and the
//! count of messages it drops for their size.

use bytes::{Bytes, BytesMut};
use scalo::grippo::framing::{ScanStep, Scanner, StreamConfig};

/// A [`Scanner`] over a codec's read buffer, giving each record as a slice of
/// the read that held it.
///
/// A message over the size limit costs that message and never the
/// connection. It is counted for [`take_discarded`](Self::take_discarded) once
/// it passes the limit.
pub(crate) struct FrameScan {
    scanner: Scanner,
    discarded: u64,
}

impl FrameScan {
    pub(crate) fn new(config: &StreamConfig) -> Self {
        Self {
            scanner: Scanner::new(config),
            discarded: 0,
        }
    }

    /// The next record in `src`, `eof` when no bytes follow it.
    pub(crate) fn next(&mut self, src: &mut BytesMut, eof: bool) -> Option<Bytes> {
        loop {
            let discarding = self.scanner.discarding();
            let step = self.scanner.next(src, eof);
            if step == ScanStep::Need {
                return None;
            }
            let taken = src.split_to(step.consume(src)).freeze();
            // grippo reports an oversize message where it ends, so count it where it passes the limit.
            match step {
                ScanStep::Record { record, .. } => return Some(taken.slice(record)),
                ScanStep::Oversize { .. } if !discarding => self.discarded += 1,
                _ if !discarding && self.scanner.discarding() => self.discarded += 1,
                _ => {}
            }
        }
    }

    /// Messages discarded for their size since the last call.
    pub(crate) fn take_discarded(&mut self) -> u64 {
        std::mem::take(&mut self.discarded)
    }

    /// Whether the rest of an oversize message is still being dropped.
    pub(crate) const fn discarding(&self) -> bool {
        self.scanner.discarding()
    }
}

/// Reads a stream through a codec the way a listener does, for the tests
/// that hold a grippo codec to the framer it replaced.
#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod equivalence {
    use std::io;

    use bytes::{Bytes, BytesMut};
    use tokio_util::codec::Decoder;

    /// Messages read from `chunks` fed in order, then the end of the stream,
    /// with the discard count and whether the frame clock would see part of a
    /// message held after each read.
    #[derive(Debug, PartialEq)]
    pub(crate) struct Read {
        pub(crate) frames: Vec<Vec<u8>>,
        pub(crate) discarded: Vec<u64>,
        pub(crate) holding: Vec<bool>,
        pub(crate) unended: bool,
    }

    pub(crate) fn read<D: Decoder<Item = Bytes, Error = io::Error>>(
        mut decoder: D,
        chunks: &[&[u8]],
        discarded: impl Fn(&mut D) -> u64,
        mid_frame: impl Fn(&D) -> bool,
    ) -> Read {
        let mut buf = BytesMut::new();
        let mut got = Read {
            frames: Vec::new(),
            discarded: Vec::new(),
            holding: Vec::new(),
            unended: false,
        };
        for chunk in chunks {
            buf.extend_from_slice(chunk);
            while let Some(frame) = decoder.decode(&mut buf).unwrap() {
                got.frames.push(frame.to_vec());
            }
            got.discarded.push(discarded(&mut decoder));
            got.holding.push(!buf.is_empty() || mid_frame(&decoder));
        }
        loop {
            match decoder.decode_eof(&mut buf) {
                Ok(Some(frame)) => got.frames.push(frame.to_vec()),
                Ok(None) => break,
                Err(_) => {
                    got.unended = true;
                    break;
                }
            }
        }
        got.discarded.push(discarded(&mut decoder));
        got
    }

    /// `data` cut into reads at `cuts`, each clamped to its length.
    pub(crate) fn chunks(data: &[u8], cuts: Vec<usize>) -> Vec<&[u8]> {
        let mut at: Vec<usize> = cuts.into_iter().map(|c| c.min(data.len())).collect();
        at.push(data.len());
        at.sort_unstable();
        at.dedup();
        let mut chunks = Vec::new();
        let mut from = 0;
        for end in at {
            chunks.push(&data[from..end]);
            from = end;
        }
        chunks
    }
}
