// Project:   dfe-receiver
// File:      fuzz/fuzz_targets/bodies.rs
// Purpose:   Fuzz target bodies, shared by the libFuzzer bins and the stable seed smoke
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One function per target, each fed hostile bytes and required not to panic.
//!
//! This file uses `dfe_receiver` and its public dependencies only, so the
//! libFuzzer bins in `fuzz/fuzz_targets` and the stable `cargo test` in
//! `tests/integration/fuzz_seeds.rs` compile the same bodies.

use std::future::Future;
use std::net::IpAddr;
use std::num::NonZeroU32;
use std::pin::pin;
use std::sync::{Arc, LazyLock};
use std::task::{Context, Poll, Waker};

use bytes::{Bytes, BytesMut};
use dfe_receiver::config::RawCapture;
use dfe_receiver::pipeline::reserve::DEFAULT_CAP;
use dfe_receiver::routing::{Header, Received, Write, strip_org_id, strip_original};
use dfe_receiver::server::budget::MAX_RECORDS;
use dfe_receiver::server::client_ip::TrustedProxies;
use dfe_receiver::server::content_encoding;
use dfe_receiver::server::flow::decoder::FlowDecoder;
use dfe_receiver::server::flow::dispatch::{
    ProtocolKind, dispatch_protocol_kind, length_sanity_check,
};
use dfe_receiver::server::fluent::convert::{
    extract_chunk_id, fluent_to_json, unsupported_compression,
};
use dfe_receiver::server::fluent::scan::{Scan, Scanner};
use dfe_receiver::server::gelf::GelfFrameDecoder;
use dfe_receiver::server::gelf::convert::gelf_to_json;
use dfe_receiver::server::http::{split_batch_body, split_json_array};
use dfe_receiver::server::lumberjack::codec::{CompressedFrames, read_frame};
use dfe_receiver::server::netflow::decoder::NetflowDecoder;
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::budget as otlp_budget;
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::convert::{
    OtlpMode, convert_logs, convert_metrics, convert_traces,
};
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::pb::collector::logs::v1::ExportLogsServiceRequest;
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::pb::collector::metrics::v1::ExportMetricsServiceRequest;
#[cfg(feature = "otlp")]
use dfe_receiver::server::otlp::pb::collector::trace::v1::ExportTraceServiceRequest;
use dfe_receiver::server::prometheus_rw::convert::{PrometheusRwMode, write_request_to_json};
use dfe_receiver::server::prometheus_rw::proto::WriteRequest;
use dfe_receiver::server::prometheus_rw::{admit, decompress};
use dfe_receiver::server::sflow::decoder::SflowDecoder;
use dfe_receiver::server::sflow::parser::parse_datagram;
use dfe_receiver::server::splunk_hec::convert::{
    RawMetadata, hec_event_to_json, parse_hec_events, raw_lines, raw_to_json,
};
use dfe_receiver::server::syslog::convert::syslog_to_json;
use dfe_receiver::server::syslog::framing::SyslogFrameDecoder;
use dfe_receiver::server::wec::envelope::{self, Bookmark, Event, Slots, System};
use dfe_receiver::server::wec::kerberos::{
    self, Check, Connection, Realm, Replays, account_salt, derive,
};
use dfe_receiver::server::wec::reply::{Fault, MAX_ENVELOPE};
use http::{HeaderMap, HeaderName, HeaderValue};
use jiff::{SignedDuration, Timestamp};
use picky_asn1::wrapper::OctetStringAsn1;
use picky_krb::crypto::CipherSuite;
use picky_krb::messages::ApReq;
use prost::Message;
use scalo::memory::{MemoryGuard, MemoryGuardConfig};
use tokio_util::codec::Decoder;

/// Most events a batched `/ingest` body may split into.
const BATCH_EVENT_CAP: usize = 100_000;

/// Most frames one run pulls off a stream.
const FRAME_CAP: usize = 4096;

/// The selector byte and the input behind it, `None` for an empty input.
fn pick(data: &[u8]) -> Option<(u8, &[u8])> {
    data.split_first().map(|(&first, rest)| (first, rest))
}

fn raw_capture(selector: u8) -> RawCapture {
    if selector & 1 == 0 {
        RawCapture::OFF
    } else {
        RawCapture::on()
    }
}

/// `/ingest` and webhook batch splitting.
pub fn http_batch(data: &[u8]) {
    let body = Bytes::copy_from_slice(data);
    for split in [split_batch_body(&body), split_json_array(&body)] {
        if let Some(Ok(parts)) = split {
            assert!(parts.len() <= BATCH_EVENT_CAP, "{} events", parts.len());
        }
    }
}

/// Request `Content-Encoding` decoding within a body limit.
pub fn content_encoding(data: &[u8]) {
    let Some((selector, body)) = pick(data) else {
        return;
    };
    let encoding = match selector % 4 {
        0 => "gzip",
        1 => "identity",
        2 => "GZIP",
        _ => "br",
    };
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_ENCODING,
        HeaderValue::from_static(encoding),
    );
    let limit = 1 + usize::from(selector) * 64;
    // The limit caps decompressed output. An identity body is bounded by the request limit instead.
    let decompressed = matches!(selector % 4, 0 | 2);
    if let Ok(decoded) = content_encoding::decode(&headers, body, limit) {
        assert!(
            !decompressed || decoded.len() <= limit,
            "{} bytes past limit {limit}",
            decoded.len()
        );
    }
}

#[cfg(feature = "otlp")]
/// OTLP request budget walk, protobuf decode and conversion, one signal per selector.
pub fn otlp(data: &[u8]) {
    let Some((selector, body)) = pick(data) else {
        return;
    };
    for mode in [OtlpMode::HyperDx, OtlpMode::Generic] {
        match selector % 3 {
            0 => {
                if otlp_budget::admit::<ExportLogsServiceRequest>(body, DEFAULT_CAP).is_ok()
                    && let Ok(request) = ExportLogsServiceRequest::decode(body)
                {
                    let _ = convert_logs(&request, mode);
                }
            }
            1 => {
                if otlp_budget::admit::<ExportTraceServiceRequest>(body, DEFAULT_CAP).is_ok()
                    && let Ok(request) = ExportTraceServiceRequest::decode(body)
                {
                    let _ = convert_traces(&request, mode);
                }
            }
            _ => {
                if otlp_budget::admit::<ExportMetricsServiceRequest>(body, DEFAULT_CAP).is_ok()
                    && let Ok(request) = ExportMetricsServiceRequest::decode(body)
                {
                    let _ = convert_metrics(&request, mode);
                }
            }
        }
    }
}

/// Prometheus remote write: the snappy block, protobuf decode, conversion.
pub fn prometheus_rw(data: &[u8]) {
    let Ok(decompressed) = decompress(data) else {
        return;
    };
    if admit(&decompressed, DEFAULT_CAP).is_err() {
        return;
    }
    let Ok(request) = WriteRequest::decode(decompressed.as_slice()) else {
        return;
    };
    for mode in [
        PrometheusRwMode::Native,
        PrometheusRwMode::OTel,
        PrometheusRwMode::HyperDx,
    ] {
        let _ = write_request_to_json(request.clone(), mode);
    }
}

/// Splunk HEC events and `/raw` lines.
pub fn splunk_hec(data: &[u8]) {
    let Some((selector, body)) = pick(data) else {
        return;
    };
    if selector & 0x80 == 0 {
        if let Ok(events) = parse_hec_events(body) {
            for event in events {
                let _ = hec_event_to_json(event);
            }
        }
        return;
    }
    let metadata = RawMetadata {
        host: Some("h".into()),
        source: (selector & 2 != 0).then(|| "s".into()),
        sourcetype: None,
        index: None,
    };
    if let Ok(lines) = raw_lines(body, &metadata) {
        assert!(lines.len() <= MAX_RECORDS, "{} lines", lines.len());
        for line in lines {
            let _ = raw_to_json(line, &metadata, raw_capture(selector), None);
        }
    }
}

/// Syslog octet-counted framing, and RFC 5424 and 3164 conversion.
pub fn syslog(data: &[u8]) {
    let Some((selector, rest)) = pick(data) else {
        return;
    };
    if selector & 0x80 != 0 {
        let mut decoder = SyslogFrameDecoder::with_max_frame(2048, 4096);
        let mut buf = BytesMut::from(rest);
        for _ in 0..FRAME_CAP {
            if !matches!(decoder.decode(&mut buf), Ok(Some(_))) {
                break;
            }
        }
        let _ = decoder.decode_eof(&mut buf);
        return;
    }
    let line = String::from_utf8_lossy(rest);
    let _ = syslog_to_json(&line, raw_capture(selector));
}

/// GELF NUL framing and message conversion.
pub fn gelf(data: &[u8]) {
    let Some((selector, rest)) = pick(data) else {
        return;
    };
    if selector & 0x80 != 0 {
        let mut decoder = GelfFrameDecoder::new(4096);
        let mut buf = BytesMut::from(rest);
        for _ in 0..FRAME_CAP {
            let Ok(Some(frame)) = decoder.decode(&mut buf) else {
                break;
            };
            let _ = gelf_to_json(&frame);
        }
        let _ = decoder.decode_eof(&mut buf);
        return;
    }
    let _ = gelf_to_json(rest);
}

/// Fluent Forward scan, MessagePack decode and conversion.
pub fn fluent(data: &[u8]) {
    let _ = Scanner::count(data);
    let mut scanner = Scanner::default();
    let Scan::Complete(end) = scanner.scan(data) else {
        return;
    };
    let Ok(value) = rmpv::decode::read_value(&mut &data[..end]) else {
        return;
    };
    let _ = unsupported_compression(&value);
    let _ = extract_chunk_id(&value);
    let _ = fluent_to_json(&value, 64 * 1024);
}

/// Lumberjack v2 frames off a stream, and a compressed block's inner frames.
pub fn lumberjack(data: &[u8]) {
    let Some((selector, rest)) = pick(data) else {
        return;
    };
    if selector & 1 != 0 {
        for frame in CompressedFrames::new(rest).take(FRAME_CAP) {
            if frame.is_err() {
                break;
            }
        }
        return;
    }
    // A byte slice never returns Pending, so one poll drives each read to its end.
    let mut reader: &[u8] = rest;
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..FRAME_CAP {
        let mut read = pin!(read_frame(&mut reader));
        match read.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(Some(_))) => {}
            Poll::Ready(_) | Poll::Pending => break,
        }
    }
}

/// UDP flow datagrams: protocol sniff, length check, then the sFlow and NetFlow decoders.
pub fn flow(data: &[u8]) {
    let kind = dispatch_protocol_kind(data);
    let _ = length_sanity_check(kind, data);
    let _ = parse_datagram(data);
    let exporter = IpAddr::from([192, 0, 2, 1]);
    if kind.is_sflow() {
        let _ = SflowDecoder::new().decode(data, exporter, kind);
    }
    if kind.is_netflow_family() {
        let mut decoder = NetflowDecoder::new(
            1000,
            100,
            dfe_receiver::server::flow::metrics::mock::flow_metrics_for_test(),
        );
        // The second packet runs against the templates the first one left behind.
        let _ = decoder.decode(data, exporter, kind);
        let _ = decoder.decode(data, exporter, kind);
    }
    if kind == ProtocolKind::Unknown {
        let _ = SflowDecoder::new().decode(data, exporter, ProtocolKind::SflowV5);
    }
}

/// `X-Forwarded-For` and `X-Real-IP` attribution behind a trusted proxy.
pub fn client_ip(data: &[u8]) {
    let Ok(proxies) = TrustedProxies::parse(&["10.0.0.0/8".into(), "fd00::/8".into()]) else {
        return;
    };
    let mut parts = data.splitn(3, |&b| b == b'\n');
    let peer = match parts.next() {
        Some([first, ..]) if first & 1 == 0 => IpAddr::from([10, 0, 0, 1]),
        _ => IpAddr::from([203, 0, 113, 9]),
    };
    let mut headers = HeaderMap::new();
    for (name, value) in [
        (HeaderName::from_static("x-forwarded-for"), parts.next()),
        (HeaderName::from_static("x-real-ip"), parts.next()),
    ] {
        if let Some(value) = value.and_then(|v| HeaderValue::from_bytes(v).ok()) {
            headers.append(name, value);
        }
    }
    let _ = proxies.client_ip(peer, &headers);
}

/// Routing's byte-level record rewrites: `_org_id` strip, original strip and header splice.
pub fn routing(data: &[u8]) {
    let Some((selector, rest)) = pick(data) else {
        return;
    };
    // Validation refuses a record that isn't UTF-8 before routing sees it.
    if std::str::from_utf8(rest).is_err() {
        return;
    }
    let payload = Bytes::copy_from_slice(rest);
    let _ = strip_org_id(payload.clone());
    let _ = strip_original(payload.clone());
    let value = "x";
    let write = |bits: u8| match bits % 3 {
        0 => Write::Keep,
        1 => Write::Append(value),
        _ => Write::Replace {
            value,
            park: bits & 8 != 0,
        },
    };
    let received = match (selector >> 4) % 3 {
        0 => Received::Skip,
        1 => Received::Append(1_700_000_000_000),
        _ => Received::Replace(1_700_000_000_000),
    };
    let header = Header {
        received,
        source: write(selector),
        org: write(selector >> 2),
    };
    let _ = header.write(payload);
}

/// A Windows host's message: the envelope, its events and bookmark, and that
/// what we echo of it is still XML.
pub fn wec_envelope(data: &[u8]) {
    let Some((selector, body)) = pick(data) else {
        return;
    };
    let kind = match selector % 4 {
        0 => None,
        1 => Some("application/soap+xml;charset=UTF-16"),
        2 => Some("application/soap+xml;charset=utf-16be"),
        _ => Some("application/soap+xml;charset=UTF-8"),
    };
    // No longer one gets this far.
    if body.len() > MAX_ENVELOPE {
        return;
    }
    let mut slots = Slots::new();
    let Ok(decoded) = envelope::decode(body, kind) else {
        return;
    };
    let text = &*decoded.text;
    let _ = System::read(text, &mut slots);
    if let Some(bookmark) = Bookmark::parse(text) {
        assert_eq!(Bookmark::parse(&bookmark.to_string()), Some(bookmark));
    }
    let Ok(read) = envelope::read(text) else {
        return;
    };
    let id = read.message_id.as_deref();
    let mut faults = vec![Fault::ActionNotSupported(&read.action)];
    faults.extend(read.not_understood.as_deref().map(Fault::NotUnderstood));
    for fault in faults {
        let answer = fault.to_xml(id);
        assert!(envelope::read(&answer).is_ok(), "{answer}");
    }
    let _ = read.bookmark.and_then(Bookmark::parse);
    if let envelope::Message::Events(events) = read.message {
        for event in events {
            if let Ok(Event::Xml(xml)) = event {
                let _ = System::read(&xml, &mut slots);
            }
        }
    }
}

/// A sign-in `wec_kerberos` starts from, made by a host at [`MADE`].
const AP_REQ: &[u8] = include_bytes!("ap_req.bin");
const MADE: &str = "2026-12-27T01:02:03.5Z";
/// The session key in its ticket.
const SESSION: [u8; 32] = [7; 32];

struct Service {
    realms: [Arc<Realm>; 1],
    key: Vec<u8>,
    connection: Connection,
    guard: Arc<MemoryGuard>,
    now: Timestamp,
}

static SERVICE: LazyLock<Option<Service>> = LazyLock::new(|| {
    let (name, account) = ("CORP.ACME.EXAMPLE", "svc-dfe-wec");
    let password = "a".repeat(64);
    let salts = vec![account_salt(name, account)];
    let key = CipherSuite::Aes256CtsHmacSha196
        .key_generator()
        .generate_key_from_password(password.as_bytes(), salts.first()?.as_bytes());
    let realm = Realm {
        name: name.to_owned(),
        account: account.to_owned(),
        keys: derive(&password, &salts).ok()?,
        salts,
        read: [0; 32],
    };
    Some(Service {
        realms: [Arc::new(realm)],
        key,
        connection: Connection {
            peer: IpAddr::from([192, 0, 2, 7]),
            names: vec!["wec.corp.acme.example".to_owned()],
            bindings: [[7; 16]; 3],
        },
        guard: Arc::new(MemoryGuard::new(MemoryGuardConfig::default())),
        now: MADE.parse().ok()?,
    })
});

/// `plain` sealed under `key`.
fn seal(key: &[u8], usage: u32, plain: &[u8]) -> Option<OctetStringAsn1> {
    let cipher = CipherSuite::Aes256CtsHmacSha196.encryptor(key, NonZeroU32::new(usage)?);
    cipher.ok()?.encrypt(plain).ok().map(OctetStringAsn1)
}

/// A Kerberos sign-in: a whole token, or the inside of the ticket or of the
/// authenticator, which only a key holder can write, sealed as it would be.
pub fn wec_kerberos(data: &[u8]) {
    let Some((selector, rest)) = pick(data) else {
        return;
    };
    let Some(service) = SERVICE.as_ref() else {
        panic!("the service's own keys don't derive");
    };
    let check = Check {
        realms: &service.realms,
        connection: &service.connection,
        skew: SignedDuration::from_secs(300),
        now: service.now,
    };
    let sealed = |whose: fn(&mut ApReq) -> &mut OctetStringAsn1, key: &[u8], usage| {
        let Ok(mut request) = picky_asn1_der::from_bytes::<ApReq>(AP_REQ) else {
            panic!("ap_req.bin isn't an AP-REQ");
        };
        *whose(&mut request) = seal(key, usage, rest)?;
        picky_asn1_der::to_vec(&request).ok()
    };
    let request = match selector % 4 {
        0 => {
            let token = data_encoding::BASE64.encode(rest);
            let header = HeaderValue::try_from(format!("Negotiate {token}")).ok();
            let replays = Replays::new(&service.guard, None);
            let _ = kerberos::sign_in(header.as_ref(), &check, |_, _| Ok(()), &replays);
            return;
        }
        1 => sealed(
            |request| &mut request.0.ticket.0.0.enc_part.0.cipher.0,
            &service.key,
            2,
        ),
        2 => sealed(
            |request| &mut request.0.authenticator.0.cipher.0,
            &SESSION,
            11,
        ),
        _ => Some(rest.to_vec()),
    };
    if let Some(request) = request {
        let checked = check.run(&request, |_, _| Ok(()));
        assert!(request != AP_REQ || checked.is_ok(), "{checked:?}");
    }
}
