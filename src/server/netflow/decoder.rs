//  Project:      dfe-receiver
//  File:         src/server/netflow/decoder.rs
//  Purpose:      NetflowDecoder -- NetFlow v5 (hand-rolled) + v9/IPFIX (netgauze)
//  Language:     Rust
//
//  License:      BUSL-1.1
//  Copyright:    (c) 2026 HYPERI PTY LIMITED

//! `NetflowDecoder` implements `FlowDecoder` for NetFlow v5, v9, and IPFIX.
//!
//! v5 is hand-rolled because `netgauze-flow-pkt` does not implement
//! NetFlow v5 -- its `FlowInfoCodec` returns `UnsupportedVersion(5)` for v5
//! datagrams. v5 has a fixed wire layout (24-byte header + N x 48-byte
//! records) per the original Cisco specification, so a small dedicated parser
//! is more straightforward than fighting the netgauze API.
//!
//! v9 and IPFIX share `netgauze_flow_pkt::codec::FlowInfoCodec`, instantiated
//! per exporter IP and observation domain, the scope a template id is unique
//! in (RFC 7011 section 3.4.3), so each cache is isolated. The canonical
//! mapping iterates the typed `ie::Field` variants that netgauze emits and
//! populates a `NetflowFields` struct. NSEL (firewallEvent / Cisco PEN=9
//! NF_F_FW_EVENT) and NAT44 (natEvent) discriminators flip `record_kind` to
//! "security_event" / "nat_translation".

use crate::server::flow::decoder::{DecodedPacket, FlowDecoder};
use crate::server::flow::dispatch::ProtocolKind;
use crate::server::flow::metrics::FlowMetrics;
use crate::server::flow::schema::CanonicalRecord;
use bytes::BytesMut;
use jiff::{SignedDuration, Timestamp};
use netgauze_flow_pkt::codec::{FlowInfoCodec, FlowInfoCodecDecoderError};
use netgauze_flow_pkt::ie::Field;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Write};
use std::net::{IpAddr, Ipv4Addr};
use thiserror::Error;
use tokio_util::codec::Decoder;

/// NetFlow v5 wire constants (RFC-equivalent: Cisco NetFlow Export Datagram Format).
const V5_HEADER_BYTES: usize = 24;
const V5_RECORD_BYTES: usize = 48;

/// Cisco private-enterprise number for the ASA NSEL information elements.
const CISCO_PEN: u32 = 9;
/// Cisco NSEL: NF_F_FW_EVENT -- enterprise IE 40005, semantically equivalent
/// to IANA IE 233 firewallEvent (u8).
const CISCO_IE_FW_EVENT: u16 = 40005;
/// Cisco NSEL: NF_F_FW_EXT_EVENT (u16).
const CISCO_IE_FW_EXT_EVENT: u16 = 33002;
/// Cisco NSEL: NF_F_USERNAME (string).
const CISCO_IE_USERNAME: u16 = 40000;
/// Cisco NSEL: NF_F_INGRESS_ACL_ID (12-byte octet array, rendered as hex).
const CISCO_IE_INGRESS_ACL_ID: u16 = 33000;
/// Cisco NSEL: NF_F_EGRESS_ACL_ID (12-byte octet array, rendered as hex).
const CISCO_IE_EGRESS_ACL_ID: u16 = 33001;

/// The two clocks a v5 or v9 export header carries for one instant: the
/// exporter's uptime in milliseconds and the wall-clock time.
///
/// A flow's `First`, `Last`, `flowStartSysUpTime` or `flowEndSysUpTime` is an
/// uptime reading, so it happened `sys_up_ms - reading` before `export`.
#[derive(Debug, Clone, Copy)]
struct UptimeAnchor {
    sys_up_ms: u32,
    export: Timestamp,
}

impl UptimeAnchor {
    /// The anchor of a v5 header, from its `unix_secs` and `unix_nsecs`. The
    /// residual nanoseconds are kept to the millisecond the flow times have,
    /// and dropped when they are not under a second.
    fn v5(sys_up_ms: u32, export_secs: u32, residual_nanos: u32) -> Option<Self> {
        let residual_ms = if residual_nanos < 1_000_000_000 {
            residual_nanos / 1_000_000
        } else {
            0
        };
        let export =
            Timestamp::from_millisecond(i64::from(export_secs) * 1000 + i64::from(residual_ms))
                .ok()?;
        Some(Self { sys_up_ms, export })
    }

    /// RFC 3339 time, in UTC to the millisecond, of an uptime reading.
    ///
    /// The 32-bit millisecond uptime wraps about every 49.7 days, so the
    /// reading's age is the difference modulo 2^32.
    fn rfc3339(self, reading_ms: u32) -> Option<String> {
        let age_ms = self.sys_up_ms.wrapping_sub(reading_ms);
        let at = self
            .export
            .checked_sub(SignedDuration::from_millis(i64::from(age_ms)))
            .ok()?;
        Some(format!("{at:.3}"))
    }
}

#[derive(Debug, Error)]
pub enum NetflowError {
    #[error("template not yet received for exporter (observation_domain={observation_domain})")]
    TemplateMiss { observation_domain: u32 },
    #[error("malformed packet: {0}")]
    Parse(String),
    #[error("io error: {0}")]
    Io(#[from] io::Error),
}

/// The receiver's error for a netgauze decode error.
///
/// netgauze reports a data set for a template not yet seen as an inner parsing
/// error whose variant differs between v9 and IPFIX. So anything but
/// `Incomplete` is a parse error, a template miss included, and
/// `dfe_flow_template_misses_total` stays at 0.
fn map_netgauze_error(err: &FlowInfoCodecDecoderError) -> NetflowError {
    match err {
        FlowInfoCodecDecoderError::IoError(s) => NetflowError::Parse(format!("io: {s}")),
        FlowInfoCodecDecoderError::Incomplete(n) => {
            NetflowError::Parse(format!("incomplete packet, need {n:?}"))
        }
        FlowInfoCodecDecoderError::UnsupportedVersion(v) => {
            NetflowError::Parse(format!("unsupported version: {v}"))
        }
        FlowInfoCodecDecoderError::IpfixParsingError(e) => {
            NetflowError::Parse(format!("ipfix: {e:?}"))
        }
        FlowInfoCodecDecoderError::NetFlowV9ParingError(e) => {
            NetflowError::Parse(format!("netflow v9: {e:?}"))
        }
    }
}

/// One decoded NetFlow record. `fields` carries the canonical mapping that
/// `render_canonical` consumes; `raw_json` is the verbatim netgauze JSON for
/// callers that want the untransformed wire view.
#[derive(Debug, Clone)]
pub struct NetflowRecord {
    pub raw_json: String,
    pub fields: NetflowFields,
}

/// Canonical fields extracted from a NetFlow record. Each `Option` here maps
/// 1:1 to a field on `CanonicalRecord`. The `record_kind` discriminator is
/// driven by NSEL (firewallEvent / Cisco PEN=9 NF_F_FW_EVENT) and NAT44
/// (natEvent) detection in the IE-iteration code.
#[derive(Debug, Clone)]
pub struct NetflowFields {
    // Core flow
    pub src_ip: Option<IpAddr>,
    pub dst_ip: Option<IpAddr>,
    pub src_port: Option<u16>,
    pub dst_port: Option<u16>,
    pub protocol: Option<u8>,
    pub ip_version: Option<u8>,
    pub bytes: Option<u64>,
    pub packets: Option<u64>,
    pub t_flow_start: Option<String>,
    pub t_flow_end: Option<String>,
    pub duration_ms: Option<u64>,
    pub tcp_flags: Option<u8>,
    pub input_iface: Option<u32>,
    pub output_iface: Option<u32>,
    pub src_as: Option<u32>,
    pub dst_as: Option<u32>,
    pub next_hop: Option<IpAddr>,
    pub sampling_rate: Option<u32>,
    pub vlan_id: Option<u16>,
    // NSEL
    pub event_type: Option<u8>,
    pub event_subtype: Option<u16>,
    pub username: Option<String>,
    pub acl_in_id: Option<String>,
    pub acl_out_id: Option<String>,
    // NAT44
    pub nat_event_type: Option<u8>,
    pub pre_nat_src_ip: Option<IpAddr>,
    pub pre_nat_dst_ip: Option<IpAddr>,
    pub pre_nat_src_port: Option<u16>,
    pub pre_nat_dst_port: Option<u16>,
    pub nat_pool_name: Option<String>,
    // Discriminator
    pub record_kind: &'static str,
}

impl Default for NetflowFields {
    fn default() -> Self {
        Self::new()
    }
}

impl NetflowFields {
    pub fn new() -> Self {
        Self {
            src_ip: None,
            dst_ip: None,
            src_port: None,
            dst_port: None,
            protocol: None,
            ip_version: None,
            bytes: None,
            packets: None,
            t_flow_start: None,
            t_flow_end: None,
            duration_ms: None,
            tcp_flags: None,
            input_iface: None,
            output_iface: None,
            src_as: None,
            dst_as: None,
            next_hop: None,
            sampling_rate: None,
            vlan_id: None,
            event_type: None,
            event_subtype: None,
            username: None,
            acl_in_id: None,
            acl_out_id: None,
            nat_event_type: None,
            pre_nat_src_ip: None,
            pre_nat_dst_ip: None,
            pre_nat_src_port: None,
            pre_nat_dst_port: None,
            nat_pool_name: None,
            record_kind: "flow",
        }
    }
}

/// Per-exporter codec state. For v9/IPFIX this carries the template caches.
/// For v5 it's unused (v5 is templateless) but the slot still exists so we
/// can do LRU bookkeeping uniformly.
struct ExporterState {
    codec: FlowInfoCodec,
    /// Every cached template, oldest first, so the cap evicts the oldest.
    arrivals: VecDeque<(TemplateFamily, u16)>,
    /// The decoder's packet count when this exporter last sent one.
    last_seen: u64,
}

/// Which of the codec's template maps a template id lives in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TemplateFamily {
    V9,
    Ipfix,
}

impl ExporterState {
    fn new() -> Self {
        Self {
            codec: FlowInfoCodec::new(),
            arrivals: VecDeque::new(),
            last_seen: 0,
        }
    }

    fn cached(&self) -> usize {
        self.codec.netflow_templates_map().len() + self.codec.ipfix_templates_map().len()
    }

    /// Hold the cache to `max` templates, evicting the oldest first. Returns
    /// how many were evicted.
    ///
    /// A template sent again replaces its entry in place, so the cache only
    /// changes size when a template arrives or is withdrawn, and only then is
    /// the arrival order brought up to date.
    fn hold_to(&mut self, max: usize) -> usize {
        if self.cached() != self.arrivals.len() {
            let v9 = self.codec.netflow_templates_map();
            let ipfix = self.codec.ipfix_templates_map();
            self.arrivals.retain(|(family, id)| match family {
                TemplateFamily::V9 => v9.contains_key(id),
                TemplateFamily::Ipfix => ipfix.contains_key(id),
            });
            let known: HashSet<(TemplateFamily, u16)> = self.arrivals.iter().copied().collect();
            let mut arrived: Vec<(TemplateFamily, u16)> = v9
                .keys()
                .map(|id| (TemplateFamily::V9, *id))
                .chain(ipfix.keys().map(|id| (TemplateFamily::Ipfix, *id)))
                .filter(|template| !known.contains(template))
                .collect();
            // One packet's templates have no order the map keeps, so ids order them.
            arrived.sort_unstable_by_key(|(_, id)| *id);
            self.arrivals.extend(arrived);
        }
        let mut evicted = 0;
        while self.arrivals.len() > max {
            let Some((family, id)) = self.arrivals.pop_front() else {
                break;
            };
            let removed = match family {
                TemplateFamily::V9 => self.codec.netflow_templates_map_mut().remove(&id).is_some(),
                TemplateFamily::Ipfix => self.codec.ipfix_templates_map_mut().remove(&id).is_some(),
            };
            evicted += usize::from(removed);
        }
        evicted
    }
}

pub struct NetflowDecoder {
    /// Keyed by exporter IP and observation domain.
    state: HashMap<(IpAddr, u32), ExporterState>,
    /// Templates one exporter may hold, v9 and IPFIX together.
    max_per_exporter: usize,
    max_exporters: usize,
    /// Packets seen, the clock `last_seen` is read against.
    packets: u64,
    metrics: FlowMetrics,
    raw: bool,
}

impl NetflowDecoder {
    pub fn new(max_per_exporter: usize, max_exporters: usize, metrics: FlowMetrics) -> Self {
        Self {
            state: HashMap::new(),
            max_per_exporter,
            max_exporters,
            packets: 0,
            metrics,
            raw: true,
        }
    }

    /// Templates cached for `source` across its observation domains, v9 and
    /// IPFIX together.
    #[cfg(test)]
    pub(crate) fn templates(&self, source: IpAddr) -> usize {
        self.state
            .iter()
            .filter(|((ip, _), _)| *ip == source)
            .map(|(_, exporter)| exporter.cached())
            .sum()
    }

    fn ensure_exporter_slot(&mut self, source: (IpAddr, u32)) -> &mut ExporterState {
        self.packets += 1;
        // At the cap a new exporter evicts the least recently heard from, so a
        // run of spoofed sources costs live exporters their templates last. The
        // oldest 1% go together, so a flood pays one scan per hundred sources.
        if !self.state.contains_key(&source) && self.state.len() >= self.max_exporters {
            let evicted = self.evict_least_recent((self.max_exporters / 100).max(1));
            self.metrics.template_evicted_total.add(evicted as u64);
        }
        // Update the size gauge after any insert/evict. Capture the length
        // through a single mutable borrow window so the gauge call doesn't
        // conflict with the `entry().or_insert_with()` borrow we return.
        let _ = self.state.entry(source).or_insert_with(ExporterState::new);
        let len = self.state.len();
        self.metrics
            .template_cache_size
            .set(&[("transport", "netflow")], len as f64);
        let exporter = self
            .state
            .get_mut(&source)
            .unwrap_or_else(|| unreachable!("slot was just inserted via entry().or_insert_with()"));
        exporter.last_seen = self.packets;
        exporter
    }

    /// Drop the `count` exporters heard from longest ago. Returns how many went.
    fn evict_least_recent(&mut self, count: usize) -> usize {
        let mut ages: Vec<(u64, (IpAddr, u32))> = self
            .state
            .iter()
            .map(|(key, exporter)| (exporter.last_seen, *key))
            .collect();
        let count = count.min(ages.len());
        if count == 0 {
            return 0;
        }
        ages.select_nth_unstable(count - 1);
        for (_, key) in &ages[..count] {
            self.state.remove(key);
        }
        count
    }
}

impl FlowDecoder for NetflowDecoder {
    type Record = NetflowRecord;
    type DecodeError = NetflowError;
    const PROTOCOL: &'static str = "netflow";

    fn decode(
        &mut self,
        data: &[u8],
        source: IpAddr,
        kind: ProtocolKind,
    ) -> Result<DecodedPacket<Self::Record>, Self::DecodeError> {
        if !kind.is_netflow_family() {
            return Err(NetflowError::Parse(format!(
                "wrong protocol kind for NetflowDecoder: {kind:?}"
            )));
        }

        match kind {
            ProtocolKind::NetflowV5 => decode_v5(data, source, self.raw),
            ProtocolKind::NetflowV9 | ProtocolKind::Ipfix => {
                let max = self.max_per_exporter;
                let raw = self.raw;
                let exporter = self.ensure_exporter_slot((source, observation_domain(data, kind)));
                let decoded = decode_v9_or_ipfix(&mut exporter.codec, data, source, kind, raw);
                let evicted = exporter.hold_to(max);
                for _ in 0..evicted {
                    self.metrics.template_evicted_total.inc();
                }
                decoded
            }
            ProtocolKind::NetflowV7 => {
                Err(NetflowError::Parse("NetFlow v7 not supported".to_string()))
            }
            _ => unreachable!("is_netflow_family guarded above"),
        }
    }

    fn render_canonical(record: &Self::Record, buf: &mut Vec<u8>) -> io::Result<()> {
        let f = &record.fields;
        let mut c = CanonicalRecord::empty();
        c.record_kind = f.record_kind;
        c.src_ip = f.src_ip;
        c.dst_ip = f.dst_ip;
        c.src_port = f.src_port;
        c.dst_port = f.dst_port;
        c.protocol = f.protocol;
        c.bytes = f.bytes;
        c.packets = f.packets;
        c.t_flow_start = f.t_flow_start.clone();
        c.t_flow_end = f.t_flow_end.clone();
        c.duration_ms = f.duration_ms;
        c.tcp_flags = f.tcp_flags;
        c.input_iface = f.input_iface;
        c.output_iface = f.output_iface;
        c.src_as = f.src_as;
        c.dst_as = f.dst_as;
        c.next_hop = f.next_hop;
        c.sampling_rate = f.sampling_rate;
        c.vlan_id = f.vlan_id;
        // NSEL
        c.event_type = f.event_type;
        c.event_subtype = f.event_subtype;
        c.username = f.username.clone();
        c.acl_in_id = f.acl_in_id.clone();
        c.acl_out_id = f.acl_out_id.clone();
        // NAT44
        c.nat_event_type = f.nat_event_type;
        c.pre_nat_src_ip = f.pre_nat_src_ip;
        c.pre_nat_dst_ip = f.pre_nat_dst_ip;
        c.pre_nat_src_port = f.pre_nat_src_port;
        c.pre_nat_dst_port = f.pre_nat_dst_port;
        c.nat_pool_name = f.nat_pool_name.clone();
        // Derive ip_version from src_ip when the wire data didn't carry an
        // explicit IE for it.
        c.ip_version = f.ip_version.or(match c.src_ip {
            Some(IpAddr::V4(_)) => Some(4),
            Some(IpAddr::V6(_)) => Some(6),
            None => None,
        });
        // Hot path: render directly into the reusable buffer via sonic-rs's
        // SIMD writer. Avoids the per-record allocation that
        // `serde_json::to_vec(&c)` introduces.
        sonic_rs::to_writer(&mut *buf, &c).map_err(io::Error::other)
    }

    fn render_raw(record: &Self::Record, buf: &mut Vec<u8>) -> io::Result<()> {
        buf.write_all(record.raw_json.as_bytes())
    }

    fn capture_raw(&mut self, on: bool) {
        self.raw = on;
    }

    fn record_kind(record: &Self::Record) -> &'static str {
        record.fields.record_kind
    }

    /// True only for `NetflowError::TemplateMiss`, which the netgauze decode
    /// path never produces, so `dfe_transport_decode_err_total{reason=
    /// "template_miss"}` stays at 0.
    fn is_template_miss(err: &Self::DecodeError) -> bool {
        matches!(err, NetflowError::TemplateMiss { .. })
    }
}

/// The observation domain a v9 (`source_id`) or IPFIX header names, 0 for a
/// header too short to carry one, which the codec then refuses.
fn observation_domain(data: &[u8], kind: ProtocolKind) -> u32 {
    let at = if kind == ProtocolKind::Ipfix { 12 } else { 16 };
    data.get(at..at + 4)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(0, u32::from_be_bytes)
}

// ----- v5 hand-rolled parser ------------------------------------------------

fn decode_v5(
    data: &[u8],
    source: IpAddr,
    raw: bool,
) -> Result<DecodedPacket<NetflowRecord>, NetflowError> {
    if data.len() < V5_HEADER_BYTES {
        return Err(NetflowError::Parse(format!(
            "v5 datagram too short: {} bytes",
            data.len()
        )));
    }
    let version = u16::from_be_bytes([data[0], data[1]]);
    if version != 5 {
        return Err(NetflowError::Parse(format!(
            "v5 decoder invoked on version {version}"
        )));
    }
    let count = u16::from_be_bytes([data[2], data[3]]) as usize;
    let expected_len = V5_HEADER_BYTES
        .checked_add(count.checked_mul(V5_RECORD_BYTES).ok_or_else(|| {
            NetflowError::Parse(format!("v5 record count {count} would overflow"))
        })?)
        .ok_or_else(|| NetflowError::Parse("v5 length overflow".to_string()))?;
    if data.len() < expected_len {
        return Err(NetflowError::Parse(format!(
            "v5 length mismatch: declared {expected_len}, actual {}",
            data.len()
        )));
    }

    let sys_uptime = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    let export_secs = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);
    let residual_nanos = u32::from_be_bytes([data[12], data[13], data[14], data[15]]);
    let anchor = UptimeAnchor::v5(sys_uptime, export_secs, residual_nanos);
    let flow_sequence = u32::from_be_bytes([data[16], data[17], data[18], data[19]]);

    let mut records = Vec::with_capacity(count);
    for i in 0..count {
        let off = V5_HEADER_BYTES + i * V5_RECORD_BYTES;
        let rec = parse_v5_record(&data[off..off + V5_RECORD_BYTES], anchor, raw)?;
        records.push(rec);
    }

    Ok(DecodedPacket {
        exporter_ip: source,
        observation_domain: 0, // v5 has no observation domain; engine_type/engine_id are in header
        packet_seq: flow_sequence,
        kind: ProtocolKind::NetflowV5,
        records,
    })
}

fn parse_v5_record(
    buf: &[u8],
    anchor: Option<UptimeAnchor>,
    raw: bool,
) -> Result<NetflowRecord, NetflowError> {
    if buf.len() < V5_RECORD_BYTES {
        return Err(NetflowError::Parse(format!(
            "v5 record short: {} bytes",
            buf.len()
        )));
    }
    let src = Ipv4Addr::new(buf[0], buf[1], buf[2], buf[3]);
    let dst = Ipv4Addr::new(buf[4], buf[5], buf[6], buf[7]);
    let next_hop = Ipv4Addr::new(buf[8], buf[9], buf[10], buf[11]);
    let input = u16::from_be_bytes([buf[12], buf[13]]);
    let output = u16::from_be_bytes([buf[14], buf[15]]);
    let pkts = u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]);
    let octets = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]);
    let first = u32::from_be_bytes([buf[24], buf[25], buf[26], buf[27]]);
    let last = u32::from_be_bytes([buf[28], buf[29], buf[30], buf[31]]);
    let src_port = u16::from_be_bytes([buf[32], buf[33]]);
    let dst_port = u16::from_be_bytes([buf[34], buf[35]]);
    // buf[36] is pad1
    let tcp_flags = buf[37];
    let protocol = buf[38];
    // buf[39] is tos
    let src_as = u16::from_be_bytes([buf[40], buf[41]]);
    let dst_as = u16::from_be_bytes([buf[42], buf[43]]);

    let mut fields = NetflowFields::new();
    fields.src_ip = Some(IpAddr::V4(src));
    fields.dst_ip = Some(IpAddr::V4(dst));
    fields.src_port = Some(src_port);
    fields.dst_port = Some(dst_port);
    fields.protocol = Some(protocol);
    fields.tcp_flags = Some(tcp_flags);
    fields.bytes = Some(u64::from(octets));
    fields.packets = Some(u64::from(pkts));
    fields.input_iface = Some(u32::from(input));
    fields.output_iface = Some(u32::from(output));
    fields.src_as = Some(u32::from(src_as));
    fields.dst_as = Some(u32::from(dst_as));
    fields.next_hop = if next_hop.is_unspecified() {
        None
    } else {
        Some(IpAddr::V4(next_hop))
    };
    fields.ip_version = Some(4);
    fields.t_flow_start = anchor.and_then(|anchor| anchor.rfc3339(first));
    fields.t_flow_end = anchor.and_then(|anchor| anchor.rfc3339(last));
    fields.duration_ms = Some(u64::from(last.wrapping_sub(first)));

    // v5 has no netgauze object to serialise, so the verbatim form is built
    // from the parsed fields.
    if !raw {
        return Ok(NetflowRecord {
            raw_json: String::new(),
            fields,
        });
    }
    let raw_json = serde_json::to_string(&V5RawJson {
        version: 5,
        src_addr: src.to_string(),
        dst_addr: dst.to_string(),
        next_hop: next_hop.to_string(),
        input,
        output,
        d_pkts: pkts,
        d_octets: octets,
        src_port,
        dst_port,
        tcp_flags,
        protocol,
        src_as,
        dst_as,
    })
    .map_err(io::Error::other)?;

    Ok(NetflowRecord { raw_json, fields })
}

#[derive(serde::Serialize)]
struct V5RawJson {
    version: u16,
    src_addr: String,
    dst_addr: String,
    next_hop: String,
    input: u16,
    output: u16,
    d_pkts: u32,
    d_octets: u32,
    src_port: u16,
    dst_port: u16,
    tcp_flags: u8,
    protocol: u8,
    src_as: u16,
    dst_as: u16,
}

// ----- v9/IPFIX via netgauze ------------------------------------------------

fn decode_v9_or_ipfix(
    codec: &mut FlowInfoCodec,
    data: &[u8],
    source: IpAddr,
    kind: ProtocolKind,
    raw: bool,
) -> Result<DecodedPacket<NetflowRecord>, NetflowError> {
    let mut buf = BytesMut::from(data);
    let flow_info = match codec.decode(&mut buf) {
        Ok(Some(f)) => f,
        Ok(None) => {
            return Err(NetflowError::Parse(
                "incomplete v9/IPFIX datagram (codec returned None)".to_string(),
            ));
        }
        Err(e) => return Err(map_netgauze_error(&e)),
    };

    let observation_domain = flow_info.observation_domain_id();
    let packet_seq = flow_info.sequence_number();
    // An IPFIX header has an export time and no uptime, so only v9 can anchor one.
    let anchor = match &flow_info {
        NetgauzeFlowInfo::NetFlowV9(packet) => {
            Timestamp::from_second(packet.unix_time().timestamp())
                .ok()
                .map(|export| UptimeAnchor {
                    sys_up_ms: packet.sys_up_time(),
                    export,
                })
        }
        NetgauzeFlowInfo::IPFIX(_) => None,
    };

    let mut records: Vec<NetflowRecord> = Vec::new();
    for (_set_id, fields) in flow_info.data_record_fields() {
        let raw_json = if raw {
            serde_json::to_string(fields).unwrap_or_else(|_| "[]".to_string())
        } else {
            String::new()
        };
        let canonical = map_fields_to_canonical(fields, anchor);
        records.push(NetflowRecord {
            raw_json,
            fields: canonical,
        });
    }
    Ok(DecodedPacket {
        exporter_ip: source,
        observation_domain,
        packet_seq,
        kind,
        records,
    })
}

/// Translate a slice of netgauze `ie::Field` into our canonical `NetflowFields`.
///
/// Cisco PEN=9 NSEL information elements (NF_F_FW_EVENT etc.) are not named
/// variants in netgauze, so they arrive as `Field::Unknown { pen: 9, id, value }`.
/// We pattern-match those
/// by IE number and decode the raw bytes inline. The IANA `firewallEvent` IE
/// (233) is exposed as a named variant and is mapped on its own arm.
///
/// The uptime readings `flowStartSysUpTime` and `flowEndSysUpTime` resolve to
/// RFC 3339 times against `anchor`. Their difference gives `duration_ms` with
/// or without one, and the times are left unset without one.
fn map_fields_to_canonical(fields: &[Field], anchor: Option<UptimeAnchor>) -> NetflowFields {
    let mut out = NetflowFields::new();
    let (mut start_up, mut end_up) = (None, None);

    for field in fields {
        match field {
            Field::flowStartSysUpTime(ms) => start_up = Some(*ms),
            Field::flowEndSysUpTime(ms) => end_up = Some(*ms),
            _ => map_single_field(field, &mut out),
        }
    }

    // An absolute millisecond time, where the record has one, wins.
    if let Some(anchor) = anchor {
        if out.t_flow_start.is_none() {
            out.t_flow_start = start_up.and_then(|ms| anchor.rfc3339(ms));
        }
        if out.t_flow_end.is_none() {
            out.t_flow_end = end_up.and_then(|ms| anchor.rfc3339(ms));
        }
    }
    if let (Some(start), Some(end)) = (start_up, end_up) {
        out.duration_ms = Some(u64::from(end.wrapping_sub(start)));
    }

    // Derive ip_version from src_ip if not explicitly set elsewhere.
    if out.ip_version.is_none() {
        out.ip_version = match out.src_ip {
            Some(IpAddr::V4(_)) => Some(4),
            Some(IpAddr::V6(_)) => Some(6),
            None => None,
        };
    }

    // Derive duration_ms from absolute start and end timestamps, where the
    // uptime readings gave none.
    if out.duration_ms.is_none()
        && let (Some(start), Some(end)) = (&out.t_flow_start, &out.t_flow_end)
        && let (Ok(s), Ok(e)) = (
            start.parse::<jiff::Timestamp>(),
            end.parse::<jiff::Timestamp>(),
        )
    {
        let delta_ms = e.duration_since(s).as_millis();
        if delta_ms >= 0 {
            out.duration_ms = Some(delta_ms as u64);
        }
    }

    out
}

/// Map a single netgauze `Field` into the canonical struct in place.
///
/// Split out of the loop body so the `match` doesn't bloat into a single
/// 200-line function and so individual arms read cleanly.
#[allow(clippy::cognitive_complexity, clippy::too_many_lines)]
fn map_single_field(field: &Field, out: &mut NetflowFields) {
    match field {
        // ----- Core flow IEs -----
        Field::sourceIPv4Address(ip) => {
            out.src_ip = Some(IpAddr::V4(*ip));
        }
        Field::sourceIPv6Address(ip) => {
            out.src_ip = Some(IpAddr::V6(*ip));
            out.ip_version = Some(6);
        }
        Field::destinationIPv4Address(ip) => {
            out.dst_ip = Some(IpAddr::V4(*ip));
        }
        Field::destinationIPv6Address(ip) => {
            out.dst_ip = Some(IpAddr::V6(*ip));
        }
        Field::sourceTransportPort(p) => {
            out.src_port = Some(*p);
        }
        Field::destinationTransportPort(p) => {
            out.dst_port = Some(*p);
        }
        Field::protocolIdentifier(p) => {
            out.protocol = Some(u8::from(*p));
        }
        Field::octetDeltaCount(n) => {
            out.bytes = Some(*n);
        }
        Field::packetDeltaCount(n) => {
            out.packets = Some(*n);
        }
        Field::tcpControlBits(flags) => {
            out.tcp_flags = Some(u8::from(*flags));
        }
        Field::ingressInterface(v) => {
            out.input_iface = Some(*v);
        }
        Field::egressInterface(v) => {
            out.output_iface = Some(*v);
        }
        Field::bgpSourceAsNumber(v) => {
            out.src_as = Some(*v);
        }
        Field::bgpDestinationAsNumber(v) => {
            out.dst_as = Some(*v);
        }
        Field::ipNextHopIPv4Address(ip) if !ip.is_unspecified() => {
            out.next_hop = Some(IpAddr::V4(*ip));
        }
        Field::ipNextHopIPv6Address(ip) if !ip.is_unspecified() => {
            out.next_hop = Some(IpAddr::V6(*ip));
        }
        Field::samplingInterval(v) | Field::samplingPacketInterval(v) => {
            out.sampling_rate = Some(*v);
        }
        Field::vlanId(v) => {
            out.vlan_id = Some(*v);
        }
        Field::flowStartMilliseconds(dt) => {
            out.t_flow_start = Some(dt.to_rfc3339());
        }
        Field::flowEndMilliseconds(dt) => {
            out.t_flow_end = Some(dt.to_rfc3339());
        }

        // ----- NSEL: IANA firewallEvent (IE 233) -----
        Field::firewallEvent(ev) => {
            out.record_kind = "security_event";
            out.event_type = Some(u8::from(*ev));
        }

        // ----- NAT44: natEvent (IE 230) + NAT addresses/ports + pool name -----
        Field::natEvent(ev) => {
            out.record_kind = "nat_translation";
            out.nat_event_type = Some(u8::from(*ev));
        }
        Field::postNATSourceIPv4Address(ip) => {
            out.pre_nat_src_ip = Some(IpAddr::V4(*ip));
        }
        Field::postNATDestinationIPv4Address(ip) => {
            out.pre_nat_dst_ip = Some(IpAddr::V4(*ip));
        }
        Field::postNAPTSourceTransportPort(p) => {
            out.pre_nat_src_port = Some(*p);
        }
        Field::postNAPTDestinationTransportPort(p) => {
            out.pre_nat_dst_port = Some(*p);
        }
        Field::natPoolName(s) => {
            out.nat_pool_name = Some(s.to_string());
        }

        // ----- Cisco PEN=9 (NSEL) IEs via netgauze's generic escape hatch -----
        //
        // netgauze names no Cisco-private NSEL fields, so they arrive as
        // `Field::Unknown { pen: 9, id, value }`. Decode
        // the raw bytes inline per Cisco's "ASA NetFlow Implementation" guide.
        Field::Unknown { pen, id, value } if *pen == CISCO_PEN => {
            map_cisco_unknown(*id, value, out);
        }
        _ => {
            // Unmapped IE -- ignore. Includes basicList/subTemplateList, vendor
            // IEs we don't decode (Nokia, Huawei, VMware, NetGauze), and many
            // niche IANA IEs we don't yet need on the canonical record.
        }
    }
}

/// Decode a Cisco PEN=9 NSEL Information Element from its raw bytes.
fn map_cisco_unknown(id: u16, value: &[u8], out: &mut NetflowFields) {
    match id {
        // NF_F_FW_EVENT (u8): semantically identical to IANA firewallEvent.
        CISCO_IE_FW_EVENT => {
            if let Some(&b) = value.first() {
                out.record_kind = "security_event";
                out.event_type = Some(b);
            }
        }
        // NF_F_FW_EXT_EVENT (u16, big-endian).
        CISCO_IE_FW_EXT_EVENT if value.len() >= 2 => {
            out.event_subtype = Some(u16::from_be_bytes([value[0], value[1]]));
        }
        // NF_F_USERNAME -- UTF-8 string, null-terminated tolerated.
        CISCO_IE_USERNAME => {
            let s = std::str::from_utf8(value)
                .unwrap_or("")
                .trim_end_matches('\0');
            if !s.is_empty() {
                out.username = Some(s.to_string());
            }
        }
        // NF_F_INGRESS_ACL_ID / NF_F_EGRESS_ACL_ID are 12-byte tuples in
        // Cisco's docs (ACL name hash + rule index). They contain non-UTF-8
        // bytes so we hex-encode for the canonical record.
        CISCO_IE_INGRESS_ACL_ID => {
            out.acl_in_id = Some(hex_encode(value));
        }
        CISCO_IE_EGRESS_ACL_ID => {
            out.acl_out_id = Some(hex_encode(value));
        }
        _ => {
            // Unmapped Cisco IE -- silently ignored. Add new arms as needed.
        }
    }
}

/// Lowercase hex encoding without separators. Small inline helper to avoid a
/// new dep for this single use site.
fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(nybble_to_hex(b >> 4));
        out.push(nybble_to_hex(b & 0x0F));
    }
    out
}

fn nybble_to_hex(n: u8) -> char {
    match n {
        0..=9 => (b'0' + n) as char,
        10..=15 => (b'a' + (n - 10)) as char,
        _ => '?',
    }
}

/// Re-export of `netgauze_flow_pkt::FlowInfo` for downstream callers that want
/// to inspect the typed netgauze object directly.
pub use netgauze_flow_pkt::FlowInfo as NetgauzeFlowInfo;
