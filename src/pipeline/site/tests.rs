// Project:   dfe-receiver
// File:      src/pipeline/site/tests.rs
// Purpose:   Tests of what a site puts in its queue
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used)]

#[cfg(feature = "transport-signed-files")]
mod files;

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use scalo::rules::{MatchConfig, RuleConfig, SetAction};
use scalo::transport::AcknowledgementsConfig;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::{AuthMode, Config, OrgBinding, SharedConfig};
use crate::metrics::Metrics;
use crate::pipeline::tests::readyz;
use crate::pipeline::{Acks, BatchOutcome, PipelineState, Target, now_millis};
use crate::relay::block::{DEAD_LETTER_FIELD, HOPS_HEADER, SITE_HEADER};
use crate::relay::config::{RelayBinding, RelayWrites};
use crate::relay::origin::Claim;
use crate::relay::site::{Fault, MAX_RECORD};
use crate::relay::testing::{config, folder, records, relay, stored};
use crate::routing::{ORG_FIELD, RECEIVED_FIELD, SOURCE_FIELD};
use crate::server::grpc::VectorService;
use crate::server::grpc::pb::vector::vector_server::Vector as _;
use crate::server::grpc::pb::vector::{HealthCheckRequest, ServingStatus};
use crate::server::raw_capture::{RAW_FIELD, RAW_TRUNCATED_FIELD};
use crate::tenancy::{Ingest, Principal};

/// The source of a record no rule picks one for.
const DEFAULT_SOURCE: &str = "main";

async fn site(config: Config) -> (PipelineState, Arc<Metrics>) {
    let metrics = Arc::new(Metrics::default());
    let state = Box::pin(PipelineState::build(
        SharedConfig::new(config),
        CancellationToken::new(),
        None,
        None,
        Some(Arc::clone(&metrics)),
    ))
    .await
    .unwrap();
    (state, metrics)
}

/// A site whose `sensor` credential writes to two orgs. `app` picks a record's
/// source, and `dns` goes to the second org.
fn two_orgs(dir: &Path) -> Config {
    let mut config = config(dir);
    config.ingest_bindings.credentials.insert(
        "sensor".to_string(),
        OrgBinding {
            orgs: vec!["acme".to_string(), "beta".to_string()],
            ..OrgBinding::default()
        },
    );
    let rule = |field: &str, app: &str, value: &str| {
        RuleConfig::new(format!("{app}-{field}"), field, SetAction::value(value))
            .matching(MatchConfig::equals("app", app))
    };
    config.rules.rules = vec![
        rule(SOURCE_FIELD, "web", "web_logs"),
        rule(SOURCE_FIELD, "dns", "dns_logs"),
        rule(ORG_FIELD, "dns", "beta"),
    ];
    config
}

fn sensor() -> Ingest {
    Ingest::sent(Principal::Credential("sensor".into()))
}

fn holding(state: &PipelineState) -> Acks {
    state.acks("test", AcknowledgementsConfig::default(), None)
}

async fn send(state: &PipelineState, payloads: &[Bytes], ingest: &Ingest) -> BatchOutcome {
    state
        .process_batch_acked(payloads, &holding(state), None, ingest)
        .await
}

/// Each store call as `<org>/<source>` of its records, with `letter` before a
/// dead letter and `-` for a field it lacks.
fn labels(calls: &[Vec<Value>]) -> Vec<Vec<String>> {
    let label = |record: &Value| {
        let field = |name: &str| record.get(name).and_then(Value::as_str).unwrap_or("-");
        let kind = record.get(DEAD_LETTER_FIELD).map_or("", |_| "letter ");
        format!("{kind}{}/{}", field(ORG_FIELD), field(SOURCE_FIELD))
    };
    calls
        .iter()
        .map(|records| records.iter().map(label).collect())
        .collect()
}

/// A record of `bytes` or a little more, in digits that zstd can at best halve.
fn noise(bytes: usize) -> Bytes {
    let mut pad = String::with_capacity(bytes + 16);
    for i in 1_u64.. {
        if pad.len() >= bytes {
            break;
        }
        let mixed = i.wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29);
        write!(pad, "{mixed:016x}").unwrap();
    }
    Bytes::from(json!({ "pad": pad }).to_string())
}

#[tokio::test]
async fn a_request_is_on_disk_and_stamped_before_its_answer() {
    for is_held in [true, false] {
        let dir = folder();
        let (state, _) = site(two_orgs(dir.path())).await;
        let sent = [
            Bytes::from_static(br#"{"app":"web","n":1}"#),
            Bytes::from_static(br#"{"app":"dns","n":2,"_org_id":"other","_timestamp_received":5}"#),
        ];

        let before = now_millis();
        let outcome = if is_held {
            send(&state, &sent, &sensor()).await
        } else {
            state.process_batch(&sent, &sensor()).await
        };
        let calls = stored(dir.path()).await;
        let after = now_millis();

        assert_eq!(outcome.accepted, 2, "held {is_held}: {outcome:?}");
        assert_eq!(
            labels(&calls),
            [["acme/web_logs", "beta/dns_logs"]],
            "held {is_held}"
        );
        for (record, n) in calls[0].iter().zip(1..) {
            assert_eq!(record["n"], n, "held {is_held}");
            let received = record[RECEIVED_FIELD].as_u64().map(u128::from);
            let is_now = received.is_some_and(|at| (before..=after).contains(&at));
            assert!(is_now, "held {is_held}: {record}");
        }
    }
}

/// `/ingest` has one answer for a request, so a refused record is stored only
/// beside one that was taken.
#[tokio::test]
async fn a_request_with_one_answer_stores_its_bad_records_beside_its_good_ones() {
    let web = Bytes::from_static(br#"{"app":"web"}"#);
    let dns = Bytes::from_static(br#"{"app":"dns"}"#);
    let text = Bytes::from_static(b"not json");
    let list = Bytes::from_static(b"[1]");
    let no_app = Bytes::from_static(br#"{"n":1}"#);
    let large = Bytes::from(json!({"app": "dns", "pad": "x".repeat(MAX_RECORD)}).to_string());
    // (case, records, what the one store call holds)
    let cases = [
        (
            "not JSON beside good",
            vec![&web, &text, &dns],
            vec!["acme/web_logs", "letter -/-", "beta/dns_logs"],
        ),
        (
            "too large beside good",
            vec![&large, &web],
            vec!["letter beta/dns_logs", "acme/web_logs"],
        ),
        (
            "a required field missing beside good",
            vec![&web, &no_app],
            vec!["acme/web_logs", "letter acme/main"],
        ),
        ("only bad", vec![&text, &list], vec![]),
        ("only too large", vec![&large], vec![]),
    ];
    for (case, sent, expected) in cases {
        let dir = folder();
        let mut config = two_orgs(dir.path());
        config.validation.required_fields = vec!["app".to_string()];
        let (state, metrics) = site(config).await;
        let sent: Vec<Bytes> = sent.into_iter().cloned().collect();

        let outcome = send(&state, &sent, &sensor().with_one_answer()).await;
        let calls = stored(dir.path()).await;

        let letters: Vec<&Value> = calls
            .iter()
            .flatten()
            .filter(|record| record.get(DEAD_LETTER_FIELD).is_some())
            .collect();
        assert_eq!(metrics.get_messages_dlq(), letters.len() as u64, "{case}");
        for letter in letters {
            let raw = letter[RAW_FIELD].as_str().unwrap().as_bytes();
            assert!(!raw.is_empty(), "{case}");
            assert!(sent.iter().any(|sent| sent.starts_with(raw)), "{case}");
        }
        if expected.is_empty() {
            assert!(calls.is_empty(), "{case}: {:?}", labels(&calls));
            assert_eq!(outcome.rejected, sent.len(), "{case}: {outcome:?}");
            let refusal = outcome.into_error().expect(case);
            assert!(!refusal.is_retryable(), "{case}: {refusal}");
        } else {
            assert_eq!(labels(&calls), [expected], "{case}");
            assert_eq!(outcome.dropped, 0, "{case}: {outcome:?}");
            assert!(outcome.into_error().is_none(), "{case}");
        }
    }
}

/// A protocol with no refusal hears yes for a record refused for good, so its
/// site keeps the record, unless the operator wants no dead letter of it.
#[tokio::test]
async fn a_refused_record_of_a_sender_that_cannot_be_told_is_stored() {
    let good = Bytes::from_static(br#"{"app":"web"}"#);
    let text = Bytes::from_static(b"not json");
    let no_app = Bytes::from_static(br#"{"n":1}"#);
    // (case, `dlq_on_invalid`, records, what is stored, records refused)
    let cases = [
        (
            "beside good",
            true,
            vec![&text, &good, &no_app],
            vec!["letter acme/-", "acme/main", "letter acme/main"],
            0,
        ),
        (
            "alone",
            true,
            vec![&text, &no_app],
            vec!["letter acme/-", "letter acme/main"],
            0,
        ),
        (
            "unwanted",
            false,
            vec![&no_app, &good, &text],
            vec!["acme/main", "letter acme/-"],
            1,
        ),
        ("unwanted alone", false, vec![&no_app], vec![], 1),
    ];
    for (case, dlq_on_invalid, sent, expected, refused) in cases {
        let dir = folder();
        let mut config = config(dir.path());
        config.routing.default_org_id = "acme".to_string();
        config.validation.required_fields = vec!["app".to_string()];
        config.validation.dlq_on_invalid = dlq_on_invalid;
        let (state, metrics) = site(config).await;
        let sent: Vec<Bytes> = sent.into_iter().cloned().collect();
        let ingest = Ingest::sent(Principal::Listener("lumberjack")).without_refusals();

        let outcome = send(&state, &sent, &ingest).await;

        let calls = stored(dir.path()).await;
        assert_eq!(labels(&calls).concat(), expected, "{case}");
        assert_eq!(outcome.rejected, refused, "{case}: {outcome:?}");
        assert_eq!(
            outcome.accepted,
            sent.len() - refused,
            "{case}: {outcome:?}"
        );
        let letters = expected.iter().filter(|label| label.starts_with("letter"));
        assert_eq!(metrics.get_messages_dlq(), letters.count() as u64, "{case}");
    }
}

/// Central tells a dead letter by `_dead_letter`, so only the site writes one.
#[tokio::test]
async fn a_senders_own_dead_letter_field_is_parked() {
    let dir = folder();
    let (state, _) = site(config(dir.path())).await;
    let ingest = Ingest::sent(Principal::Listener("http")).with_one_answer();
    let sent = [
        Bytes::from_static(br#"{"_dead_letter":"old","_raw":"text","n":1}"#),
        Bytes::from_static(br#"{"_raw":"text","\u005fdead_letter":{"a":2}}"#),
        Bytes::from_static(br#"{"_dead_letter_original":1,"_dead_letter":"new","_raw":"t"}"#),
        Bytes::from_static(br#"{"n":{"_dead_letter":"nested"},"_raw":"_dead_letter"}"#),
    ];
    assert_eq!(send(&state, &sent, &ingest).await.accepted, sent.len());

    let calls = stored(dir.path()).await.concat();
    let parked = format!("{DEAD_LETTER_FIELD}_original");
    for record in &calls {
        assert!(record.get(DEAD_LETTER_FIELD).is_none(), "{record}");
        assert!(
            !crate::routing::is_letter(record.to_string().as_bytes()),
            "{record}"
        );
    }
    assert_eq!(calls[0][&parked], "old");
    assert_eq!(
        (&calls[0][RAW_FIELD], &calls[0]["n"]),
        (&json!("text"), &json!(1))
    );
    assert_eq!(calls[1][&parked], json!({"a": 2}));
    assert_eq!(calls[2][&parked], 1);
    assert_eq!(calls[2][format!("{parked}_2")], "new");
    assert_eq!(calls[3]["n"], json!({"_dead_letter": "nested"}));
}

#[tokio::test]
async fn a_record_over_the_limit_once_stamped_is_refused_or_cut_by_its_listener() {
    let ingest = Ingest::sent(Principal::Listener("http")).with_one_answer();
    let otlp = Ingest::sent(Principal::Listener("otlp"));
    let syslog = Ingest::built(Principal::Listener("syslog"), "syslog").without_refusals();
    for (listener, ingest, source, is_refused) in [
        ("ingest", ingest, DEFAULT_SOURCE, true),
        ("otlp", otlp, DEFAULT_SOURCE, false),
        ("syslog", syslog, "syslog", false),
    ] {
        let dir = folder();
        let (state, _) = site(config(dir.path())).await;
        let padded = |pad: usize| {
            let mut record = json!({ "pad": "x".repeat(pad) });
            if let Some(stamp) = ingest.listener_stamp() {
                record[SOURCE_FIELD] = stamp.into();
            }
            [Bytes::from(record.to_string())]
        };
        assert_eq!(send(&state, &padded(0), &ingest).await.accepted, 1);
        let room = MAX_RECORD - stored(dir.path()).await[0][0].to_string().len();

        let fits = send(&state, &padded(room), &ingest).await;
        assert_eq!(fits.accepted, 1, "{listener}: {fits:?}");
        let over = padded(room + 1);
        assert!(
            over[0].len() < MAX_RECORD,
            "{listener}: over as it was sent"
        );
        let outcome = send(&state, &over, &ingest).await;

        let mut calls = stored(dir.path()).await;
        let whole = format!("default/{source}");
        let mut expected = vec![vec![whole.clone()], vec![whole.clone()]];
        if is_refused {
            assert_eq!(labels(&calls), expected, "{listener}");
            let refusal = outcome.into_error().expect(listener);
            assert!(!refusal.is_retryable(), "{listener}: {refusal}");
            continue;
        }
        expected.push(vec![format!("letter {whole}")]);
        assert_eq!(labels(&calls), expected, "{listener}");
        assert_eq!(outcome.accepted, 1, "{listener}: {outcome:?}");
        let letter = calls.remove(2).remove(0);
        assert!(letter.to_string().len() <= MAX_RECORD, "{listener}");
        assert_eq!(letter[RAW_TRUNCATED_FIELD], true, "{listener}");
        let raw = letter[RAW_FIELD].as_str().unwrap();
        assert!(raw.contains(r#""pad":"xxx"#), "{listener}");
        assert!(raw.len() > MAX_RECORD - 1024, "{listener}: {}", raw.len());
        assert!(!raw.contains(ORG_FIELD), "{listener}");
    }
}

#[tokio::test]
async fn a_listener_that_picks_a_topic_gives_its_records_their_source() {
    let dir = folder();
    let (state, _) = site(two_orgs(dir.path())).await;
    let sent = vec![
        Bytes::from_static(br#"{"app":"web","_source":"other"}"#),
        Bytes::from_static(b"not json"),
    ];

    let outcome = state
        .process_batch_to_topic(
            state.reservation(),
            sent,
            &[1],
            "runzero_land",
            "runzero",
            &holding(&state),
            &sensor().with_one_answer(),
        )
        .await;

    assert_eq!(outcome.accepted, 1, "{outcome:?}");
    assert_eq!(
        labels(&stored(dir.path()).await),
        [["acme/runzero", "letter -/runzero"]]
    );
}

/// Central's address takes each connection and closes it.
#[tokio::test]
async fn a_full_disk_stops_a_site_and_a_dead_link_does_not() {
    let central = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", central.local_addr().unwrap());
    let tries = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&tries);
    let link = tokio::spawn(async move {
        while let Ok((connection, _)) = central.accept().await {
            drop(connection);
            counted.fetch_add(1, Ordering::Relaxed);
        }
    });
    let dir = folder();
    let mut config = config(dir.path());
    let mut relay = relay(dir.path(), &endpoint);
    relay.max_disk_bytes = 8 * 1024 * 1024;
    config.relay = Some(relay);
    let (state, _) = site(config).await;
    state.watch_listeners(Vec::new());
    let http = Ingest::sent(Principal::Listener("http")).with_one_answer();
    let record = [noise(800 * 1024)];

    assert_eq!(send(&state, &record, &http).await.accepted, 1);
    tokio::time::timeout(Duration::from_secs(30), async {
        while tries.load(Ordering::Relaxed) < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the site stopped trying central");
    assert!(readyz(&state), "the link is down and the disk isn't");
    let outcome = send(&state, &record, &http).await;
    assert_eq!(outcome.accepted, 1, "{outcome:?}");

    let mut taken = 2;
    let refusal = loop {
        assert!(taken < 64, "never filled");
        let outcome = send(&state, &record, &http).await;
        if outcome.accepted == 0 {
            break outcome.into_error().expect("an answer");
        }
        taken += 1;
    };
    assert!(refusal.is_retryable(), "{refusal}");
    assert!(!state.takes_records(), "full, and still taking records");
    assert!(!readyz(&state), "full, and still ready");
    assert!(!state.probe_ready(), "full, and ready on the ingest port");
    assert!(
        !state.is_healthy(),
        "full, and healthy on a protocol's port"
    );
    let (hec, _) = crate::server::splunk_hec::health(&state);
    assert_eq!(hec, axum::http::StatusCode::SERVICE_UNAVAILABLE);
    let acks = holding(&state);
    let grpc = VectorService::new(Arc::new(state), Arc::new(Metrics::default()), acks);
    let answer = grpc.health_check(tonic::Request::new(HealthCheckRequest::default()));
    let status = answer.await.unwrap().into_inner().status();
    assert_eq!(status, ServingStatus::NotServing);
    let kept: usize = stored(dir.path()).await.iter().map(Vec::len).sum();
    assert_eq!(kept, taken, "a record answered for isn't on disk");
    link.abort();
}

/// The credential of a site that writes `org` and `source`.
fn passing_on(org: &str, source: &str, forwards: &[&str]) -> OrgBinding {
    let relay = RelayBinding {
        writes: vec![RelayWrites {
            org: org.into(),
            sources: vec![source.into()],
        }],
        forwards: forwards.iter().map(ToString::to_string).collect(),
    };
    OrgBinding {
        relay: Some(relay),
        ..OrgBinding::default()
    }
}

/// A request's records are all validated by the config it came under.
#[tokio::test]
async fn one_request_is_validated_by_one_config_across_a_reload() {
    let dir = folder();
    let mut config = config(dir.path());
    let credentials = &mut config.ingest_bindings.credentials;
    credentials.insert("site-a".into(), passing_on("acme", "web", &[]));
    config.server.auth.mode = AuthMode::Bearer;
    config.server.auth.bearer.tokens = vec!["site-a:token-a".into()];
    let (state, _) = site(config.clone()).await;
    let before = state.routes();
    config.validation.required_fields = vec!["n".into()];
    state.reload_config(config).await.unwrap();

    let site_a = Ingest::relayed(Principal::Credential("site-a".into()), 5);
    let http = Ingest::sent(Principal::Listener("http"));
    let record = [Bytes::from_static(br#"{"_org_id":"acme","_source":"web"}"#)];
    for (when, routes, is_letter) in [("before", before, false), ("after", state.routes(), true)] {
        for (sender, ingest) in [("site-a", &site_a), ("http", &http)] {
            let run = state.run_under(&routes, &record, Target::Routed, ingest, None, None);
            let outcome = run.await;
            assert_eq!(outcome.accepted, 1, "{when}, {sender}: {outcome:?}");
            let calls = stored(dir.path()).await;
            let last = &calls.last().expect(when)[0];
            let found = last.get(DEAD_LETTER_FIELD).is_some();
            assert_eq!(found, is_letter, "{when}, {sender}: {last}");
        }
    }
}

/// The debug file has what the site stored as a record, and no dead letter.
#[tokio::test]
async fn a_dead_letter_is_not_copied_to_the_debug_file() {
    use crate::sink::Sink as _;

    let dir = folder();
    let mut config = config(dir.path());
    let copies = dir.path().join("copies");
    config.file_sink.enabled = true;
    config.file_sink.path = copies.display().to_string();
    let (state, _) = site(config).await;
    let large = Bytes::from(json!({"pad": "x".repeat(MAX_RECORD)}).to_string());
    let sent = [large, Bytes::from_static(br#"{"n":1}"#)];

    let syslog = Ingest::sent(Principal::Listener("syslog"));
    let outcome = send(&state, &sent, &syslog).await;
    assert_eq!(outcome.accepted, 2, "{outcome:?}");
    state.file_sink.as_ref().unwrap().flush().await.unwrap();
    let copies = std::fs::read_to_string(copies).unwrap();
    let copies: Vec<Value> = copies
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let numbers: Vec<&Value> = copies.iter().map(|copy| &copy["n"]).collect();
    assert_eq!(numbers, [&json!(1)]);
}

/// `outer` sends one block with its own records and those of `site-a`.
#[tokio::test]
async fn a_block_of_another_site_is_queued_under_the_names_of_its_sites() {
    let dir = folder();
    let mut config = config(dir.path());
    config.validation.required_fields = vec!["n".to_string()];
    config.ingest_bindings.credentials.extend([
        ("outer".into(), passing_on("rim", "mail", &["site-a"])),
        ("site-a".into(), passing_on("acme", "web", &[])),
    ]);
    let (state, _) = site(config).await;

    let of = |site: &str, hops: u64| Claim::Of {
        site: site.into(),
        hops,
    };
    let own = r#"{"_org_id":"rim","_source":"mail","n":1}"#;
    let web = r#"{"_org_id":"acme","_source":"web","n":2}"#;
    let no_n = r#"{"_org_id":"acme","_source":"web"}"#;
    let letter = r#"{"_dead_letter":"too_large","_raw":"x"}"#;
    // (case, claim, record, its site and hops once queued, the reason it's a dead letter)
    let cases = [
        ("its own", Claim::Own, own, Some(("outer", "1")), None),
        (
            "site-a's",
            of("site-a", 1),
            web,
            Some(("site-a", "2")),
            None,
        ),
        ("8 hops", of("site-a", 8), web, Some(("site-a", "9")), None),
        (
            "9 hops",
            of("site-a", 9),
            web,
            Some(("site-a", "1")),
            Some(Fault::Loop.reason()),
        ),
        (
            "broken headers",
            Claim::Broken,
            web,
            Some(("outer", "1")),
            Some(Fault::BadSite.reason()),
        ),
        (
            "outer's pair as site-a",
            of("site-a", 1),
            own,
            Some(("site-a", "1")),
            Some(Fault::NotAllowed.reason()),
        ),
        (
            "not JSON",
            of("site-a", 1),
            "not json",
            Some(("site-a", "1")),
            Some(Fault::Invalid.reason()),
        ),
        (
            "a required field missing",
            of("site-a", 1),
            no_n,
            Some(("site-a", "1")),
            Some("missing required field: n"),
        ),
        (
            "a letter",
            of("site-a", 3),
            letter,
            Some(("site-a", "4")),
            None,
        ),
        (
            "a letter of a site off the list",
            of("site-z", 3),
            letter,
            Some(("outer", "4")),
            Some(Fault::BadSite.reason()),
        ),
        (
            "a letter with 9 hops",
            of("site-a", 9),
            letter,
            None,
            Some(Fault::LoopEnded.reason()),
        ),
    ];
    let sent = cases.each_ref().map(|case| Bytes::from(case.2));
    let claims = cases.each_ref().map(|case| case.1.clone());
    let outer = Principal::Credential("outer".into());
    let block = Ingest::relayed(outer, 5).claiming(claims.to_vec());
    let outcome = send(&state, &sent, &block).await;

    assert_eq!(outcome.accepted, sent.len(), "{outcome:?}");
    let calls = records(dir.path()).await;
    assert_eq!(calls.len(), 1, "one store call for the block");
    let mut queued = calls[0].iter();
    for (case, _, record, name, reason) in &cases {
        let Some((name, hops)) = name else {
            continue;
        };
        let found = queued.next().expect(case);
        let headers = found.headers.iter();
        let headers: Vec<(&str, &[u8])> = headers.map(|(k, v)| (&**k, &**v)).collect();
        let expected = [
            (SITE_HEADER, name.as_bytes()),
            (HOPS_HEADER, hops.as_bytes()),
        ];
        assert_eq!(headers, expected, "{case}");
        let Some(reason) = reason else {
            assert_eq!(found.payload, record.as_bytes(), "{case}");
            continue;
        };
        let wrapped: Value = serde_json::from_slice(&found.payload).unwrap();
        let expected = json!({ (DEAD_LETTER_FIELD): reason, (RAW_FIELD): record });
        assert_eq!(wrapped, expected, "{case}");
    }
    assert!(queued.next().is_none(), "the letter that was dropped");

    let tallies = outcome.tallies.iter().map(|tally| {
        let faults = tally.faults.iter().filter(|(_, count)| *count > 0);
        let faults: Vec<(Fault, u64)> = faults.collect();
        (&*tally.site, tally.records, tally.letters, faults)
    });
    let of_site_a = vec![
        (Fault::Invalid, 2),
        (Fault::NotAllowed, 1),
        (Fault::Loop, 1),
        (Fault::LoopEnded, 1),
    ];
    let expected = [
        ("outer", 3, 0, vec![(Fault::BadSite, 2)]),
        ("site-a", 8, 1, of_site_a),
    ];
    assert_eq!(tallies.collect::<Vec<_>>(), expected);
}
