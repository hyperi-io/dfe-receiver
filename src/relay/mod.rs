// Project:   dfe-receiver
// File:      src/relay/mod.rs
// Purpose:   Passing records from one receiver to another
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Blocks of records from receivers at other sites.
//!
//! A relay is a receiver at a remote site that hands its records to this one.
//! Its credential names the site and the pairs of org and source it may write.
//! Each block it sends carries the number of records in it, and is answered
//! with that number once every record is delivered or dead-lettered.
//!
//! [`block`], [`site`] and [`origin`] know no protocol. `http` is
//! `POST /ingest`, and `otlp` the two OTLP ports.
//!
//! The site's own half is `sending`, its settings, and `outbound`, its queue on
//! disk, sent on over OTLP, as NDJSON or as signed files. Over OTLP `report` tells
//! central how far behind it is. A receiver with both halves passes other sites'
//! records on, each under its site's name.

pub mod block;
pub mod config;
pub mod gate;
pub(crate) mod http;
pub mod metrics;
pub mod origin;
#[cfg(feature = "otlp")]
pub(crate) mod otlp;
#[cfg(feature = "otlp")]
pub mod outbound;
#[cfg(feature = "otlp")]
mod owner;
#[cfg(feature = "otlp")]
mod report;
pub(crate) mod sending;
pub mod site;
mod startup;
#[cfg(all(test, feature = "otlp"))]
pub(crate) mod testing;

pub(crate) use startup::{Delivery, validate};
