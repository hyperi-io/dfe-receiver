//  Project:      dfe-receiver
//  File:         src/server/netflow/tests/template_miss.rs
//  Purpose:      Test a data record with no template in NetflowDecoder
//  Language:     Rust
//
//  License:      BUSL-1.1
//  Copyright:    (c) 2026 HYPERI PTY LIMITED

//! A data record referencing a never-declared template ID produces a
//! `NetflowError::Parse(...)`: the decoder does not tell "template not yet
//! received" from a hard parse error.

use crate::server::flow::decoder::FlowDecoder;
use crate::server::flow::dispatch::ProtocolKind;
use crate::server::netflow::decoder::{NetflowDecoder, NetflowError};
use std::net::IpAddr;

/// Build a NetFlow v9 datagram with a data flowset (id=256) but NO matching
/// template -- the decoder cannot interpret the record without the template.
fn build_v9_data_record_without_template() -> Vec<u8> {
    // v9 header is 20 bytes.
    let mut pkt = vec![0u8; 32];
    pkt[0..2].copy_from_slice(&9u16.to_be_bytes()); // version 9
    pkt[2..4].copy_from_slice(&1u16.to_be_bytes()); // count = 1 flowset
    pkt[4..8].copy_from_slice(&0u32.to_be_bytes()); // sys_uptime
    pkt[8..12].copy_from_slice(&1_700_000_000u32.to_be_bytes()); // unix_secs
    pkt[12..16].copy_from_slice(&0u32.to_be_bytes()); // seq
    pkt[16..20].copy_from_slice(&0u32.to_be_bytes()); // source_id
    // Data flowset header
    pkt[20..22].copy_from_slice(&256u16.to_be_bytes()); // flowset id = 256 (data, not template)
    pkt[22..24].copy_from_slice(&12u16.to_be_bytes()); // length = 12
    // 8 bytes of opaque data (decoder has no template to interpret it)
    // bytes 24-31 already zero from the initial allocation
    pkt
}

#[test]
fn data_record_without_template_returns_error() {
    let pkt = build_v9_data_record_without_template();
    let mut decoder = NetflowDecoder::new(
        1000,
        10000,
        crate::server::flow::metrics::mock::flow_metrics_for_test(),
    );
    let exporter: IpAddr = "127.0.0.1".parse().unwrap();
    let result = decoder.decode(&pkt, exporter, ProtocolKind::NetflowV9);
    assert!(
        result.is_err(),
        "expected decode error for missing-template data record"
    );

    let err = result.unwrap_err();
    assert!(
        matches!(err, NetflowError::Parse(_) | NetflowError::Io(_)),
        "expected a Parse error; got {err:?}"
    );
}
