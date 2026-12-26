// Project:   dfe-receiver
// File:      src/server/rows.rs
// Purpose:   Write converted records one at a time, each at its own size
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The records a converter writes.

use bytes::Bytes;

/// A record's text, without the room its buffer grew past it.
pub(crate) fn exact(record: Vec<u8>) -> Bytes {
    Bytes::from(record.into_boxed_slice())
}

/// Converted records, each written as it is made and held at its own size. The
/// buffer they are written in is shared, so only the largest grows it.
#[derive(Default)]
pub(crate) struct Rows {
    written: Vec<Bytes>,
    buffer: Vec<u8>,
}

impl Rows {
    /// Write `record` as JSON.
    pub(crate) fn push(&mut self, record: &impl serde::Serialize) -> serde_json::Result<()> {
        self.buffer.clear();
        serde_json::to_writer(&mut self.buffer, record)?;
        self.written.push(Bytes::copy_from_slice(&self.buffer));
        Ok(())
    }

    pub(crate) fn into_records(self) -> Vec<Bytes> {
        self.written
    }
}
