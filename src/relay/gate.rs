// Project:   dfe-receiver
// File:      src/relay/gate.rs
// Purpose:   Where a relay credential is accepted
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Which listeners take a relay credential.

use std::sync::Arc;

use crate::pipeline::PipelineState;
use crate::relay::{block, metrics};
use crate::tenancy::{Listener, Principal};

/// The listeners that check a relay's records. One goes in here once it
/// answers a block with the number of records stored.
const TAKES_BLOCKS: &[Listener] = &[Listener::Http, Listener::Otlp];

/// Refuses a relay credential at every listener that takes no blocks.
#[derive(Clone)]
pub struct Gate(Option<Arc<PipelineState>>);

impl Gate {
    /// The gate under the credentials `pipeline` binds, as a reload leaves them.
    #[must_use]
    pub fn of(pipeline: &Arc<PipelineState>) -> Self {
        Self(Some(Arc::clone(pipeline)))
    }

    /// A gate where no credential is a relay's.
    #[cfg(test)]
    pub(crate) fn no_relays() -> Self {
        Self(None)
    }

    /// Whether listener `transport` turns `principal` away.
    #[must_use]
    pub fn refuses(&self, principal: &Principal, transport: &str) -> bool {
        self.0
            .as_ref()
            .is_some_and(|pipeline| pipeline.is_relay(principal))
            && !TAKES_BLOCKS
                .iter()
                .any(|listener| listener.label() == transport)
    }

    /// Record contact with the site `principal` is the relay credential of.
    pub(crate) fn heard_from(&self, principal: &Principal) {
        if let Some(pipeline) = &self.0
            && let Ok(site) = block::site_of(pipeline, principal)
        {
            metrics::contact(site, block::now_ms());
        }
    }
}
