// Project:   dfe-receiver
// File:      src/relay/config.rs
// Purpose:   What a relay credential may write
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `relay` section of a credential's binding.

use serde::{Deserialize, Serialize};

/// What the site a credential names may write. The credential id is the site.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayBinding {
    /// The orgs the site writes to, each with the sources it may write there.
    /// A record of any other pair is dead-lettered.
    pub writes: Vec<RelayWrites>,

    /// The sites whose records this one passes on, each a relay credential
    /// here. It names them over OTLP: `POST /ingest` takes its own records
    /// alone.
    pub forwards: Vec<String>,
}

/// One org a site writes to.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RelayWrites {
    /// The org, as a record's `_org_id` names it.
    pub org: String,

    /// The sources, as a record's `_source` names them.
    pub sources: Vec<String>,
}
