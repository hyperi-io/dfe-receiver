// Project:   dfe-receiver
// File:      tests/integration/kafka_in.rs
// Purpose:   Records read from topics on a real Kafka broker
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `kafka_in` listener, reading one real broker and writing to the same one
//! or another.

#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::large_futures)]

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use dfe_receiver::config::{Config, KafkaInConfig, OrgBinding, SharedConfig};
use dfe_receiver::metrics::Metrics;
use dfe_receiver::pipeline::PipelineState;
use dfe_receiver::server::kafka_in::KafkaInHandler;
use dfe_receiver::server::traits::ProtocolHandler;
use dfe_receiver::tenancy::Listener;
use rdkafka::admin::{AdminClient, AdminOptions, AlterConfig, ResourceSpecifier};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaResult;
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use reqwest::StatusCode;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::common::peers::{Receiver, Reload, free_addr};
use crate::common::{
    KafkaHandle, KafkaTestConfig, create_partitioned, create_topic, eventually, kafka_backend,
    kafka_plain_config, start_kafka_container, test_topic, test_topic_suffix,
};
use crate::relay::{DEAD, dead_letters, held, landed, numbers};
use crate::{skip_if_no_docker, test_name};

/// How long the slowest build host gets to move every record.
const PATIENCE: Duration = Duration::from_mins(3);
const PARTITIONS: i32 = 3;
const ORG: &str = "acme";
/// What an output topic takes in one record, where the test has no other size.
const LARGEST: usize = 1024 * 1024;
/// The blocks the listener has offered, as `/metrics` spells them.
const BLOCKS: &str = "receiver_requests_total{transport=\"kafka_in\"}";

/// A topic to read, and the config of a receiver that reads it into `stored`.
pub(crate) struct Bed {
    input: KafkaTestConfig,
    output: KafkaTestConfig,
    topic: String,
    stored: String,
    pub(crate) config: Config,
    dir: tempfile::TempDir,
}

impl Bed {
    /// A topic of `input` read into one of `output` that takes records up to
    /// `largest` bytes.
    async fn new(input: KafkaTestConfig, output: KafkaTestConfig, largest: usize) -> Self {
        let (topic, suffix) = (test_topic("kafka-in"), test_topic_suffix());
        create_partitioned(&input, &topic, PARTITIONS, &[]).await;
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::common::config();
        let stored = format!("{}{suffix}", config.routing.default_source);
        let largest = largest.to_string();
        create_topic(&output, &stored, &[("max.message.bytes", &largest)]).await;
        config.kafka = output.to_receiver_kafka_config();
        config.loader.transport = "kafka".into();
        config.routing.topic_suffix = suffix;
        config.routing.dlq.enabled = true;
        config.routing.dlq.mode = "file_only".into();
        config.routing.dlq.file_enabled = true;
        config.routing.dlq.file_path = dir.path().join(DEAD).display().to_string();
        config.kafka_in = reading(&input, &topic);
        let binding = OrgBinding {
            orgs: vec![ORG.into()],
            ..OrgBinding::default()
        };
        let listeners = &mut config.ingest_bindings.listeners;
        listeners.insert(Listener::KafkaIn, binding);
        Self {
            input,
            output,
            topic,
            stored,
            config,
            dir,
        }
    }

    /// On the run's shared broker, `None` only where Docker is down outside CI.
    pub(crate) async fn shared(largest: usize) -> Option<(KafkaHandle, Self)> {
        let (handle, input) = kafka_backend().await?;
        let (_, output) = kafka_backend().await?;
        Some((handle, Self::new(input, output, largest).await))
    }

    /// The config with one record to an output request and one request at a
    /// time, so a few thousand records take seconds.
    fn slow(&self) -> Config {
        let mut config = self.config.clone();
        for key in [
            "batch.num.messages",
            "max.in.flight.requests.per.connection",
        ] {
            let overrides = &mut config.kafka.librdkafka_overrides;
            overrides.insert(key.into(), "1".into());
        }
        config
    }

    /// Produce `payloads` to one partition after another, each under a key and
    /// headers that claim another org and source.
    pub(crate) async fn produce(&self, payloads: Vec<Vec<u8>>) {
        let producer: BaseProducer = self.client().create().unwrap();
        let topic = self.topic.clone();
        let sent = tokio::task::spawn_blocking(move || {
            for (partition, payload) in (0..PARTITIONS).cycle().zip(&payloads) {
                let headers = OwnedHeaders::new();
                let headers = ["_org_id", "_source"].iter().fold(headers, |all, key| {
                    let value = Some("other");
                    all.insert(Header { key, value })
                });
                let record = BaseRecord::to(&topic)
                    .partition(partition)
                    .key("other")
                    .headers(headers)
                    .payload(payload);
                producer.send(record).map_err(|(e, _)| e).unwrap();
            }
            producer.flush(PATIENCE).unwrap();
        });
        sent.await.unwrap();
    }

    async fn produce_numbers(&self, numbers: Range<u64>) {
        self.produce(numbers.map(numbered).collect()).await;
    }

    /// The records of the topic that no committed offset has passed.
    async fn uncommitted(&self) -> i64 {
        let deadline = Instant::now() + PATIENCE;
        loop {
            // A new group's coordinator answers nothing at first.
            match self.read_uncommitted().await {
                Ok(left) => return left,
                Err(e) => assert!(Instant::now() < deadline, "offsets of the group: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    async fn read_uncommitted(&self) -> KafkaResult<i64> {
        let consumer: BaseConsumer = self.client().create().unwrap();
        let topic = self.topic.clone();
        let read = tokio::task::spawn_blocking(move || {
            let wait = Duration::from_secs(10);
            let mut asked = TopicPartitionList::new();
            asked.add_partition_range(&topic, 0, PARTITIONS - 1);
            let committed = consumer.committed_offsets(asked, wait)?;
            let mut left = 0;
            for partition in committed.elements() {
                let (low, high) = consumer.fetch_watermarks(&topic, partition.partition(), wait)?;
                left += match partition.offset() {
                    Offset::Offset(next) => high - next,
                    _ => high - low,
                };
            }
            Ok(left)
        });
        read.await.unwrap()
    }

    /// Wait until `members` consumers share the topic and the group has settled.
    async fn wait_for_members(&self, members: usize) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let consumer: BaseConsumer = self.client().create().unwrap();
            let group = group(&self.topic);
            let settled = tokio::task::spawn_blocking(move || {
                let listed = consumer.fetch_group_list(Some(&group), Duration::from_secs(10));
                listed.is_ok_and(|listed| {
                    listed
                        .groups()
                        .iter()
                        .any(|group| group.state() == "Stable" && group.members().len() == members)
                })
            });
            let settled = settled.await.unwrap();
            if settled {
                return;
            }
            assert!(Instant::now() < deadline, "never {members} in the group");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    fn client(&self) -> ClientConfig {
        let mut client = ClientConfig::new();
        client
            .set("bootstrap.servers", &self.input.brokers)
            .set("group.id", group(&self.topic));
        self.input.apply_sasl(&mut client);
        client
    }

    /// Wait until every offset of the topic is committed.
    pub(crate) async fn wait_until_read(&self) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let left = self.uncommitted().await;
            if left == 0 {
                return;
            }
            assert!(Instant::now() < deadline, "{left} records not committed");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// How many records are stored, repeats among them.
    async fn count(&self) -> u64 {
        held(&self.output, &self.stored).await
    }

    /// Wait until some of `of` records are stored, and not yet all of them.
    async fn wait_until_part_stored(&self, of: u64) {
        let deadline = Instant::now() + PATIENCE;
        loop {
            let stored = self.count().await;
            assert!(stored < of, "all {of} stored before the test stepped in");
            if stored > 0 {
                return;
            }
            assert!(Instant::now() < deadline, "nothing stored");
        }
    }

    /// Assert that each of records `0..of` is stored, and print the repeats.
    async fn assert_all_stored(&self, of: u64) {
        let stored = numbers(&self.output, &self.stored).await;
        let lost: Vec<u64> = (0..of).filter(|n| !stored.contains(n)).collect();
        assert!(lost.is_empty(), "{} of {of} not stored", lost.len());
        let repeats = self.count().await - of;
        eprintln!("{of} records stored, and {repeats} repeats");
    }

    /// Put a file where the dead letter directory was, so none can be written.
    fn close_dead_letters(&self) {
        let dir = self.dir.path().join(DEAD);
        std::fs::rename(&dir, self.dir.path().join("aside")).unwrap();
        std::fs::write(&dir, "not a directory").unwrap();
    }

    fn open_dead_letters(&self) {
        let dir = self.dir.path().join(DEAD);
        std::fs::remove_file(&dir).unwrap();
        std::fs::rename(self.dir.path().join("aside"), &dir).unwrap();
    }

    fn dead(&self) -> Vec<Value> {
        let dir = self.dir.path().join(DEAD);
        if !dir.exists() {
            return Vec::new();
        }
        let dead = dead_letters(&dir);
        let entries = dead.lines().map(serde_json::from_str);
        entries.collect::<Result<_, _>>().expect("dead letters")
    }
}

fn group(topic: &str) -> String {
    format!("{topic}-readers")
}

fn numbered(n: u64) -> Vec<u8> {
    json!({"n": n}).to_string().into_bytes()
}

/// 8,000 letters that compress to about half, the same ones at each call.
fn pad() -> String {
    let bytes = (0..250_u32).flat_map(|n| Sha256::digest(n.to_be_bytes()));
    bytes.map(|byte| char::from(b'a' + byte % 16)).collect()
}

/// A listener on `topic` of `kf`, in a group that misses a lost member in seconds.
fn reading(kf: &KafkaTestConfig, topic: &str) -> KafkaInConfig {
    let kafka = json!({
        "brokers": [kf.brokers],
        "topics": [topic],
        "group": group(topic),
        "security_protocol": kf.security_protocol.to_lowercase(),
        "sasl_mechanism": kf.sasl_mechanism,
        "sasl_username": kf.sasl_user,
        "sasl_password": kf.sasl_password,
        "librdkafka_overrides": {
            "session.timeout.ms": "6000",
            "max.poll.interval.ms": "10000",
        },
    });
    serde_json::from_value(json!({"enabled": true, "kafka": kafka})).unwrap()
}

/// Set `key` of `topic` to `value`.
async fn set_topic(kf: &KafkaTestConfig, topic: &str, key: &str, value: &str) {
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", &kf.brokers);
    kf.apply_sasl(&mut client);
    let admin: AdminClient<DefaultClientContext> = client.create().unwrap();
    let change = AlterConfig::new(ResourceSpecifier::Topic(topic)).set(key, value);
    let changed = admin.alter_configs([&change], &AdminOptions::new()).await;
    for topic in changed.unwrap() {
        topic.expect("topic changed");
    }
}

/// Start the built receiver on `config`, and return where it takes `/ingest`.
async fn start(config: &Config) -> (Receiver, SocketAddr) {
    launch(config).await.expect("receiver")
}

async fn launch(config: &Config) -> Result<(Receiver, SocketAddr), String> {
    Receiver::start_as_is(None, || {
        let addr = free_addr();
        let mut config = config.clone();
        config.server.bind_address = addr.to_string();
        (config, vec![addr], addr)
    })
    .await
}

/// Wait until `series` of `receiver` is over zero.
async fn wait_for_metric(receiver: &Receiver, series: &str) {
    let deadline = Instant::now() + PATIENCE;
    while receiver.metric(series).await.unwrap_or_default() < 1.0 {
        assert!(
            Instant::now() < deadline,
            "{series}: {}",
            receiver.log_text()
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Every record of three partitions is stored once under the listener's org,
/// whatever its key and headers say. One that can't be stored is dead-lettered
/// with its reason, beside good ones and with none, and every offset moves on.
#[tokio::test]
async fn each_record_is_stored_once_or_dead_lettered() {
    const RECORDS: u64 = 3_000;
    let Some((_handle, bed)) = Bed::shared(2_000).await else {
        return;
    };
    let bad = || {
        vec![
            br#"{"n": "#.to_vec(),
            Vec::new(),
            json!({"pad": pad()}).to_string().into_bytes(),
            format!("{{\"n\":{}{}}}", "[".repeat(65), "]".repeat(65)).into_bytes(),
        ]
    };
    let mut payloads: Vec<_> = (0..RECORDS / 2).map(numbered).collect();
    payloads.extend(bad());
    payloads.extend((RECORDS / 2..RECORDS).map(numbered));
    bed.produce(payloads).await;
    let (receiver, _) = start(&bed.config).await;
    bed.wait_until_read().await;
    assert_eq!(bed.dead().len(), 4, "{:?}", bed.dead());
    // Each in a block of its own.
    for record in bad() {
        bed.produce(vec![record]).await;
        bed.wait_until_read().await;
    }

    let count = usize::try_from(bed.count().await).unwrap();
    let records = landed(&bed.output, &bed.stored, count).await;
    let read: Vec<_> = records.iter().filter_map(|r| r["n"].as_u64()).collect();
    assert_eq!(read, (0..RECORDS).collect::<Vec<_>>());
    let source = &*bed.config.routing.default_source;
    for record in &records {
        assert_eq!(record["_org_id"], ORG, "{record}");
        assert_eq!(record["_source"], source, "{record}");
        assert!(!record["_timestamp_received"].is_null(), "{record}");
    }

    let dead = bed.dead();
    let reasons = dead.iter().filter_map(|entry| entry["reason"].as_str());
    let reasons: BTreeSet<_> = reasons.collect();
    assert_eq!((dead.len(), reasons.len()), (8, 4), "{dead:?}");
    let errors = receiver.metric("records_error_total").await;
    // The two the broker refused were taken, then dead-lettered.
    assert_eq!(errors, Some(6.0), "each record refused here, once");
    let blocks = receiver.metric(BLOCKS).await;
    assert!(blocks >= Some(2.0), "{blocks:?}");
}

/// A record no dead letter queue takes, among good ones, stops the reading with
/// nothing dropped, and each good one is stored once. The reading goes on when
/// the queue takes the record.
#[tokio::test]
async fn a_record_the_dead_letters_cannot_take_is_held() {
    const RECORDS: u64 = 300;
    // `None` where nothing is dropped, as no such series is there.
    const DROPS: [&str; 3] = [
        "pipeline_dead_letters_dropped_total",
        "receiver_records_dropped_total",
        "receiver_records_rejected_total{outcome=\"dropped\"}",
    ];
    for in_a_file in [true, false] {
        let Some((_handle, bed)) = Bed::shared(LARGEST).await else {
            return;
        };
        let mut config = bed.config.clone();
        let dead = format!("{}-dead", bed.topic);
        if !in_a_file {
            create_topic(&bed.output, &dead, &[("max.message.bytes", "100")]).await;
            config.routing.dlq.mode = "kafka_only".into();
            config.routing.dlq.file_enabled = false;
            config.routing.dlq.topic.clone_from(&dead);
        }
        let mut payloads: Vec<_> = (0..RECORDS).map(numbered).collect();
        payloads.insert(100, br#"{"n": "#.to_vec());
        let (receiver, _) = start(&config).await;
        if in_a_file {
            bed.close_dead_letters();
        }
        bed.produce(payloads).await;
        wait_for_metric(&receiver, "backpressure_events_total").await;
        // Several offers of the record, at 2 s apart at most.
        tokio::time::sleep(Duration::from_secs(8)).await;
        let log = receiver.log_text();
        assert!(bed.uncommitted().await > 0, "{in_a_file}: {log}");
        for series in DROPS {
            let dropped = receiver.metrics(series).await;
            assert!(
                dropped.values().all(|n| *n == 0.0),
                "{in_a_file}: {dropped:?}"
            );
        }

        if in_a_file {
            bed.open_dead_letters();
        } else {
            set_topic(&bed.output, &dead, "max.message.bytes", "1048576").await;
        }
        bed.wait_until_read().await;
        bed.assert_all_stored(RECORDS).await;
        assert_eq!(bed.count().await, RECORDS, "{in_a_file}: stored again");
        let dead = if in_a_file {
            u64::try_from(bed.dead().len()).unwrap()
        } else {
            held(&bed.output, &dead).await
        };
        assert_eq!(dead, 1, "{in_a_file}");
    }
}

/// A receiver stopped while it holds a record leaves the offset uncommitted,
/// and the next one dead-letters the record.
#[tokio::test]
async fn a_stopped_receiver_leaves_the_record_it_held() {
    let Some((_handle, bed)) = Bed::shared(LARGEST).await else {
        return;
    };
    let (mut receiver, _) = start(&bed.config).await;
    bed.close_dead_letters();
    bed.produce(vec![br#"{"n": "#.to_vec()]).await;
    wait_for_metric(&receiver, "backpressure_events_total").await;
    let stopped = receiver.terminate(Duration::from_mins(1)).await;
    assert!(stopped, "{}", receiver.log_text());
    assert_eq!(bed.uncommitted().await, 1);

    bed.open_dead_letters();
    let (_receiver, _) = start(&bed.config).await;
    bed.wait_until_read().await;
    assert_eq!(bed.dead().len(), 1);
}

/// While the output broker answers nothing the block is offered again, no
/// offset passes a record that isn't stored, and the consumer keeps its place.
#[tokio::test]
async fn records_wait_out_an_output_broker_outage() {
    const RECORDS: u64 = 5_000;
    skip_if_no_docker!();
    let Some((_handle, input)) = kafka_backend().await else {
        return;
    };
    let started = start_kafka_container(test_name!()).await;
    let (broker, bootstrap) = started.expect("Kafka container");
    let bed = Bed::new(input, kafka_plain_config(&bootstrap), LARGEST).await;
    bed.produce_numbers(0..RECORDS).await;
    let (receiver, _) = start(&bed.slow()).await;
    bed.wait_until_part_stored(RECORDS).await;
    broker.pause().await.expect("pause the broker");
    wait_for_metric(&receiver, "backpressure_events_total").await;
    // Past the poll interval the group drops a consumer nobody polls.
    tokio::time::sleep(Duration::from_secs(12)).await;
    let left = bed.uncommitted().await;
    bed.wait_for_members(1).await;
    broker.unpause().await.expect("unpause the broker");
    let missing = RECORDS.saturating_sub(bed.count().await);
    assert!(left >= i64::try_from(missing).unwrap(), "{left} {missing}");

    bed.wait_until_read().await;
    bed.assert_all_stored(RECORDS).await;
    let log = receiver.log_text();
    assert!(!log.to_lowercase().contains("poll interval"), "{log}");
}

/// A receiver whose input broker is down from the start is ready and takes
/// requests, and reads the topic once the broker answers.
#[tokio::test]
async fn an_input_broker_that_is_down_leaves_the_receiver_ready() {
    skip_if_no_docker!();
    let Some((_handle, output)) = kafka_backend().await else {
        return;
    };
    let started = start_kafka_container(test_name!()).await;
    let (broker, bootstrap) = started.expect("Kafka container");
    let bed = Bed::new(kafka_plain_config(&bootstrap), output, LARGEST).await;
    bed.produce_numbers(0..100).await;
    broker.pause().await.expect("pause the broker");
    let (receiver, addr) = start(&bed.config).await;
    let post = reqwest::Client::new()
        .post(format!("http://{addr}/ingest"))
        .body(numbered(100));
    assert_eq!(post.send().await.unwrap().status(), StatusCode::OK);
    // Long enough for a consumer to see that nothing answers.
    for _ in 0..10 {
        let probe = reqwest::get(format!("http://{addr}/readyz")).await.unwrap();
        assert_eq!(probe.status(), StatusCode::OK);
        assert_eq!(receiver.readyz().await, 200, "{}", receiver.log_text());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    broker.unpause().await.expect("unpause the broker");
    bed.wait_until_read().await;
    bed.assert_all_stored(101).await;
}

/// A receiver killed in the middle of a block reads the block again when it
/// comes back.
#[tokio::test]
async fn a_killed_receiver_reads_on_from_what_it_stored() {
    const RECORDS: u64 = 5_000;
    let Some((_handle, bed)) = Bed::shared(LARGEST).await else {
        return;
    };
    bed.produce_numbers(0..RECORDS).await;
    let (mut receiver, _) = start(&bed.slow()).await;
    bed.wait_until_part_stored(RECORDS).await;
    receiver.kill().await;
    assert!(bed.count().await < RECORDS, "all stored before the kill");

    let (_receiver, _) = start(&bed.config).await;
    bed.wait_until_read().await;
    bed.assert_all_stored(RECORDS).await;
}

/// Two receivers share the partitions, and one takes them all once the other
/// is stopped in the middle of a block.
#[tokio::test]
async fn a_second_receiver_takes_over_the_partitions() {
    const RECORDS: u64 = 10_000;
    let Some((_handle, bed)) = Bed::shared(LARGEST).await else {
        return;
    };
    let (mut first, _) = start(&bed.slow()).await;
    let (second, _) = start(&bed.slow()).await;
    bed.wait_for_members(2).await;
    bed.produce_numbers(0..RECORDS / 2).await;
    for receiver in [&first, &second] {
        wait_for_metric(receiver, BLOCKS).await;
    }
    let stopped = first.terminate(Duration::from_mins(1)).await;
    assert!(stopped, "{}", first.log_text());
    bed.produce_numbers(RECORDS / 2..RECORDS).await;
    bed.wait_until_read().await;
    bed.wait_for_members(1).await;
    bed.assert_all_stored(RECORDS).await;
}

/// A topic the receiver writes to stops a start and a reload, also where the
/// same reload no longer reads it.
#[tokio::test]
async fn a_topic_the_receiver_writes_to_is_refused() {
    let Some((_handle, bed)) = Bed::shared(LARGEST).await else {
        return;
    };
    let mut own = bed.config.clone();
    own.kafka_in = reading(&bed.input, &bed.stored);
    let error = launch(&own).await.err().expect("no start on its own topic");
    for part in [&*bed.stored, "kafka_in.kafka.topics", "routing."] {
        assert!(error.contains(part), "{part}: {error}");
    }

    let (receiver, addr) = start(&bed.config).await;
    let mut writes = bed.config.clone();
    writes.server.bind_address = addr.to_string();
    writes.routing.dlq.topic.clone_from(&bed.topic);
    let mut swapped = writes.clone();
    swapped.kafka_in = KafkaInConfig::default();
    for config in [&writes, &swapped] {
        let reload = receiver.reload(config).await.unwrap();
        let Reload::Refused(line) = reload else {
            unreachable!("live. Log:\n{}", receiver.log_text());
        };
        assert!(line.contains("routing.dlq"), "{line}");
    }
}

/// With no memory left the listener takes nothing, and it reads on once there is.
#[tokio::test]
async fn memory_pressure_stops_the_reading() {
    let Some((_handle, bed)) = Bed::shared(LARGEST).await else {
        return;
    };
    let mut config = bed.config.clone();
    config.buffer.memory_limit = 256 * 1024 * 1024;
    let shared = SharedConfig::new(config.clone());
    let pipeline = PipelineState::new(shared, CancellationToken::new()).await;
    let pipeline = Arc::new(pipeline.unwrap());
    let metrics = Arc::new(Metrics::default());
    let (state, counts) = (Arc::clone(&pipeline), Arc::clone(&metrics));
    let handler = KafkaInHandler::new(config.kafka_in, state, counts);
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let task = tokio::spawn(async move { handler.start(stop).await });
    bed.produce_numbers(0..10).await;
    bed.wait_until_read().await;

    let guard = pipeline.memory_guard();
    let taken = guard.limit_bytes();
    guard.add_bytes(taken);
    // The gate samples the pressure, so give it a few rounds.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let before = metrics.get_requests_total();
    bed.produce_numbers(10..1_000).await;
    let took = || metrics.get_requests_total() > before;
    let took = eventually(Duration::from_secs(10), took).await;
    assert!(!took, "took a block with no memory left");
    assert_eq!(bed.count().await, 10);

    guard.release(taken);
    bed.wait_until_read().await;
    bed.assert_all_stored(1_000).await;
    shutdown.cancel();
    task.await.unwrap().expect("a clean stop");
}
