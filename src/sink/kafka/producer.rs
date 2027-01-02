//! The sink's producer, and its replacement once a fatal error has ended it.
//!
//! librdkafka ends an idempotent producer for good on a fatal error, after which
//! it refuses every send until the process builds another.

use std::mem::ManuallyDrop;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::RwLock;
use rdkafka::config::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::producer::{Producer, PurgeConfig, ThreadedProducer};
use scalo::backoff::Backoff;
use tokio::sync::Notify;
use tracing::{info, warn};

use super::{DeliveryObserver, DeliveryState};
use crate::error::{Error, Result};

/// The wait before each rebuild, as scalo's own transport waits.
const REBUILD_BACKOFF: Backoff = Backoff::new(Duration::from_secs(5), Duration::from_mins(1));

/// How long a producer runs after a rebuild for the next wait to start short again.
const REBUILD_QUIET: Duration = Duration::from_mins(5);

/// How often a producer is asked for a fatal error that no callback reported.
const ASK_EVERY: Duration = Duration::from_secs(5);

/// How long one rebuild waits for the delivery reports of the ended producer.
const SETTLE_WITHIN: Duration = Duration::from_secs(10);

/// One of the sink's producers, which its senders share and a rebuild replaces.
pub(super) struct ProducerSlot {
    config: ClientConfig,
    delivery: Arc<DeliveryState>,

    /// Whether it sends one record to a request.
    alone: bool,

    /// `None` until the first [`build`](Self::build).
    pub(super) current: RwLock<Option<ThreadedProducer<DeliveryObserver>>>,

    /// Whether a fatal error ended `current`, written with `current` locked.
    ended: AtomicBool,

    /// Wakes [`rebuild_ended`].
    wake: Notify,
}

/// Which of the slot's producers this is, counted from 0.
fn number(current: Option<&ThreadedProducer<DeliveryObserver>>) -> Option<u64> {
    current.map(|producer| producer.client().context().build)
}

impl ProducerSlot {
    pub(super) fn new(config: ClientConfig, delivery: Arc<DeliveryState>, alone: bool) -> Self {
        Self {
            config,
            delivery,
            alone,
            current: RwLock::new(None),
            ended: AtomicBool::new(false),
            wake: Notify::new(),
        }
    }

    pub(super) fn is_built(&self) -> bool {
        self.current.read().is_some()
    }

    /// Whether a fatal error ended the producer and no other replaced it yet.
    pub(super) fn is_ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// Build a producer and put it in place of the current one.
    ///
    /// # Errors
    ///
    /// librdkafka's refusal to create the client, with the current one kept.
    pub(super) fn build(self: &Arc<Self>) -> std::result::Result<(), KafkaError> {
        let replaces = number(self.current.read().as_ref());
        let build = replaces.map_or(0, |number| number + 1);
        // Swapped with the old one, which drops with the lock released: that joins its poll thread.
        let mut producer = Some(self.config.create_with_context(DeliveryObserver {
            state: Arc::clone(&self.delivery),
            alone: self.alone,
            slot: Arc::downgrade(self),
            build,
        })?);
        {
            let mut current = self.current.write();
            if number(current.as_ref()) == replaces {
                std::mem::swap(&mut *current, &mut producer);
                self.ended.store(false, Ordering::Release);
            }
        }
        // An error it reported before it was in place marked nothing.
        self.has_ended(build);
        Ok(())
    }

    /// Ask the producer in place whether a fatal error ended it.
    fn ask(&self) {
        let in_place = number(self.current.read().as_ref());
        if let Some(build) = in_place {
            self.has_ended(build);
        }
    }

    /// Whether a fatal error ended producer number `build`, marking the slot when
    /// that is the one in place.
    pub(super) fn has_ended(&self, build: u64) -> bool {
        let current = self.current.read();
        let Some(producer) = current.as_ref() else {
            return false;
        };
        let in_place = producer.client().context().build;
        if build != in_place {
            // Only an ended producer is replaced, and a later one isn't in place yet.
            return build < in_place;
        }
        if self.is_ended() {
            return true;
        }
        let Some((code, detail)) = producer.client().fatal_error() else {
            return false;
        };
        if !self.ended.swap(true, Ordering::AcqRel) {
            warn!(
                ?code,
                detail,
                alone = self.alone,
                "a fatal error ended a Kafka producer. Its records are queued again or their \
                 senders told to retry, and it is rebuilt"
            );
            self.wake.notify_one();
        }
        true
    }

    /// Replace an ended producer once every record it held has its report, or
    /// return `false` when none has ended. Blocks.
    fn rebuild(self: &Arc<Self>) -> Result<bool> {
        let ended = self.current.read().clone();
        let Some(ended) = ended.filter(|_| self.is_ended()) else {
            return Ok(false);
        };
        ended.purge(PurgeConfig::default().queue().inflight());
        let started = Instant::now();
        while ended.in_flight_count() > 0 {
            if started.elapsed() >= SETTLE_WITHIN {
                return Err(Error::Transport(
                    "the ended producer still has delivery reports to give".into(),
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        self.build()
            .map_err(|e| Error::Transport(format!("failed to create Kafka producer: {e}")))?;
        Ok(true)
    }

    /// Let go of a reference taken on the producer's own poll thread, which can't
    /// join itself should that be the last one.
    pub(super) fn release(self: Arc<Self>) {
        let Some(last) = Arc::into_inner(self) else {
            return;
        };
        let last = ManuallyDrop::new(last);
        let closer = std::thread::Builder::new().name("kafka-close".to_string());
        if let Err(error) = closer.spawn(move || drop(ManuallyDrop::into_inner(last))) {
            warn!(%error, "no thread to close a Kafka producer on, so it stays open");
        }
    }
}

/// Rebuild the slot's producer each time a fatal error ends it, until the sink is
/// dropped.
pub(super) async fn rebuild_ended(slot: Arc<ProducerSlot>) {
    let mut endings = 0_u32;
    let mut last_rebuild: Option<tokio::time::Instant> = None;
    loop {
        if !slot.is_ended() {
            let _ = tokio::time::timeout(ASK_EVERY, slot.wake.notified()).await;
            slot.ask();
            continue;
        }
        if last_rebuild.is_some_and(|at| at.elapsed() >= REBUILD_QUIET) {
            endings = 0;
        }
        endings = endings.saturating_add(1);
        tokio::time::sleep(REBUILD_BACKOFF.delay(endings)).await;
        last_rebuild = Some(tokio::time::Instant::now());
        let rebuilding = Arc::clone(&slot);
        match tokio::task::spawn_blocking(move || rebuilding.rebuild()).await {
            Ok(Ok(true)) => {
                metrics::counter!("transport_producer_rebuilds_total", "transport" => "kafka")
                    .increment(1);
                info!("rebuilt the Kafka producer a fatal error ended");
            }
            Ok(Ok(false)) => {}
            Ok(Err(error)) => warn!(%error, "the Kafka producer rebuild failed"),
            Err(error) => warn!(%error, "the Kafka producer rebuild task failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::message::Message;
    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::DefaultProducerContext;
    use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};
    use rdkafka::{Offset, TopicPartitionList};

    use super::*;
    use crate::config::KafkaConfig;
    use crate::metrics::testing::CounterTotals;
    use crate::sink::kafka::{KafkaSink, Settlement, Settling, Waiter, enqueue, producer_config};
    use crate::sink::{Confirmation, Sink};

    const TOPIC: &str = "events";
    const REBUILDS: &str = "transport_producer_rebuilds_total";

    /// The broker's answer to a batch whose sequence it can't follow, fatal for the
    /// oldest request in flight.
    const LOST_COUNT: RDKafkaRespErr =
        RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER;

    type Cluster = MockCluster<'static, DefaultProducerContext>;

    /// One broker serving one partition, and a config that sends it ten records to a
    /// request and one request at a time, so the log keeps the order of the sends.
    fn one_partition() -> (Cluster, KafkaConfig) {
        let cluster = MockCluster::new(1).expect("a mock cluster");
        cluster.create_topic(TOPIC, 1, 1).expect("a topic");
        let mut config = KafkaConfig {
            brokers: vec![cluster.bootstrap_servers()],
            ..KafkaConfig::default()
        };
        for (key, value) in [
            ("max.in.flight.requests.per.connection", "1"),
            ("batch.num.messages", "10"),
        ] {
            config
                .librdkafka_overrides
                .insert(key.to_string(), value.to_string());
        }
        (cluster, config)
    }

    /// Have the broker end the producer with the next request, and answer slowly
    /// enough for later records to queue behind it.
    fn end_the_next_request(cluster: &Cluster) {
        cluster
            .broker_round_trip_time(1, Duration::from_millis(500))
            .expect("a slower broker");
        cluster.request_errors(RDKafkaApiKey::Produce, &[LOST_COUNT]);
    }

    fn answer_at_once(cluster: &Cluster) {
        cluster
            .broker_round_trip_time(1, Duration::ZERO)
            .expect("a prompt broker");
    }

    /// The payloads in the topic's log once it holds `count`, and any that land in the
    /// second after.
    fn landed(cluster: &Cluster, count: usize) -> Vec<String> {
        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "reader")
            .create()
            .expect("a consumer");
        let mut start = TopicPartitionList::new();
        start
            .add_partition_offset(TOPIC, 0, Offset::Beginning)
            .expect("an offset");
        reader.assign(&start).expect("an assignment");
        let mut payloads = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            match reader.poll(Duration::from_secs(1)) {
                Some(Ok(record)) => {
                    let payload = record.payload().unwrap_or_default();
                    payloads.push(String::from_utf8_lossy(payload).into_owned());
                }
                Some(Err(error)) => panic!("the log did not read: {error}"),
                None if payloads.len() >= count => break,
                None => {}
            }
        }
        payloads
    }

    async fn until(what: &str, holds: impl Fn() -> bool) {
        let started = Instant::now();
        while !holds() {
            assert!(started.elapsed() < Duration::from_secs(40), "never {what}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn answer(held: Confirmation) -> Result<()> {
        tokio::time::timeout(Duration::from_secs(20), held.confirmed())
            .await
            .expect("the held record is answered")
    }

    fn waiter(payload: &str, with: Settlement) -> Waiter<Settlement> {
        Waiter {
            topic: Box::from(TOPIC),
            payload: Bytes::copy_from_slice(payload.as_bytes()),
            with,
        }
    }

    /// A slot with its first producer built.
    fn built(config: &KafkaConfig, delivery: &Arc<DeliveryState>) -> Arc<ProducerSlot> {
        let config = config.to_scalo_kafka_config_for_producer().unwrap();
        let client = producer_config(&config, None).unwrap();
        let slot = Arc::new(ProducerSlot::new(client, Arc::clone(delivery), false));
        slot.build().unwrap();
        slot
    }

    /// Records answered at enqueue land once each on the producer after the one that
    /// held them, twice running, and the second wait is the longer.
    #[tokio::test]
    async fn records_an_ended_producer_held_land_on_the_next_one() {
        let totals = CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let (cluster, config) = one_partition();
        let sink = KafkaSink::new(&config, None).unwrap();
        let mut sent = Vec::new();

        for (round, least_wait) in [(1_u64, 4), (2, 8)] {
            let opener = format!("{round} opener");
            let held = sink.confirm(TOPIC, &Bytes::from(opener.clone())).unwrap();
            answer(held).await.expect("the broker takes the opener");
            sent.push(opener);

            end_the_next_request(&cluster);
            let started = Instant::now();
            for index in 0..100 {
                let record = format!("{round} {index}");
                sink.send(TOPIC, Bytes::from(record.clone())).await.unwrap();
                sent.push(record);
            }
            let held = sink.confirm(TOPIC, &Bytes::from_static(b"held")).unwrap();
            let told = answer(held).await;
            assert!(matches!(told, Err(Error::Transport(_))), "{told:?}");

            let refused = sink.send(TOPIC, Bytes::from_static(b"refused")).await;
            assert!(matches!(refused, Err(Error::Transport(_))), "{refused:?}");
            assert!(!sink.is_healthy());
            until("settled", || sink.outstanding() == 100).await;
            let stranded = sink
                .flush_within(Duration::from_millis(500))
                .await
                .expect_err("100 records wait for the next producer")
                .to_string();
            assert!(stranded.contains("with 100 messages"), "{stranded}");

            answer_at_once(&cluster);
            sink.flush_within(Duration::from_secs(40)).await.unwrap();
            let waited = started.elapsed();
            assert!(waited >= Duration::from_secs(least_wait), "{waited:?}");
            assert!(sink.is_healthy());
            until("counted", || totals.total(REBUILDS) == round).await;
        }

        let mut log = landed(&cluster, sent.len());
        log.sort();
        sent.sort();
        assert_eq!(log, sent);
    }

    /// The producer that sends one record to a request is rebuilt as the main one is.
    #[tokio::test]
    async fn the_one_record_producer_is_rebuilt() {
        let totals = CounterTotals::default();
        let _recorder = metrics::set_default_local_recorder(&totals);
        let (cluster, config) = one_partition();
        let sink = KafkaSink::new(&config, None).unwrap();
        let oversize = &sink.delivery.oversize;
        let hold = |payload| {
            let (told, held) = Confirmation::pending();
            oversize.push(waiter(payload, Box::new(Settling::Confirmed(told))));
            held
        };
        answer(hold("opener")).await.expect("the broker takes it");

        end_the_next_request(&cluster);
        let mut sent = vec!["opener".to_string()];
        for index in 0..5 {
            let record = index.to_string();
            oversize.push(waiter(&record, Box::new(Settling::Answered)));
            sent.push(record);
        }
        let told = answer(hold("held")).await;
        assert!(matches!(told, Err(Error::Transport(_))), "{told:?}");
        answer_at_once(&cluster);

        answer(hold("after"))
            .await
            .expect("the rebuilt producer delivers");
        sent.push("after".to_string());
        sink.flush_within(Duration::from_secs(20)).await.unwrap();
        until("counted", || totals.total(REBUILDS) == 1).await;
        assert!(sink.is_healthy());
        let mut log = landed(&cluster, sent.len());
        log.sort();
        sent.sort();
        assert_eq!(log, sent);
    }

    /// A fatal error while nothing is sent takes health down until the rebuild.
    #[tokio::test]
    async fn an_idle_producer_is_rebuilt() {
        let (cluster, config) = one_partition();
        let denied = RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED;
        cluster.request_errors(RDKafkaApiKey::InitProducerId, &[denied]);
        let sink = KafkaSink::new(&config, None).unwrap();
        until("down", || !sink.is_healthy()).await;
        until("back up", || sink.is_healthy()).await;
        let held = sink.confirm(TOPIC, &Bytes::from_static(b"{}")).unwrap();
        answer(held).await.expect("the rebuilt producer delivers");
    }

    /// What a replaced producer still reports counts as an ended one's, and marks
    /// nothing on the producer in its place.
    #[test]
    fn a_replaced_producer_marks_nothing() {
        let (_cluster, config) = one_partition();
        let slot = built(&config, &Arc::new(DeliveryState::new()));
        slot.build().unwrap();
        assert!(slot.has_ended(0));
        assert!(!slot.has_ended(1) && !slot.has_ended(2));
        assert!(!slot.is_ended());
    }

    /// A rebuild goes on only once every record has its report, in flight or queued,
    /// and the last report's callback has returned.
    #[test]
    fn a_rebuild_settles_every_record_first() {
        let (cluster, config) = one_partition();
        let delivery = Arc::new(DeliveryState::new());
        delivery.resends.store(true, Ordering::Relaxed);
        let slot = built(&config, &delivery);
        let send = |record: &str| {
            let payload = Bytes::copy_from_slice(record.as_bytes());
            let answered = Box::new(Settling::Answered);
            assert!(enqueue(&slot, &delivery, TOPIC, &payload, answered).is_ok());
        };
        let awaiting = || delivery.awaiting_report.load(Ordering::Acquire);
        send("opener");
        let started = Instant::now();
        while awaiting() > 0 {
            assert!(started.elapsed() < Duration::from_secs(20), "not delivered");
            std::thread::sleep(Duration::from_millis(10));
        }

        // Longer than a rebuild waits, so the request in flight needs the purge.
        cluster
            .broker_round_trip_time(1, Duration::from_mins(1))
            .expect("a slower broker");
        let records: Vec<String> = (0..100).map(|index| index.to_string()).collect();
        for record in &records {
            send(record);
        }
        std::thread::sleep(Duration::from_secs(1));
        slot.ended.store(true, Ordering::Release);

        // A report logs its topic's first failure, so it waits for this lock.
        let stall = delivery.logged.read();
        let rebuilding = Arc::clone(&slot);
        let rebuild = std::thread::spawn(move || rebuilding.rebuild());
        std::thread::sleep(Duration::from_secs(2));
        let went_on = rebuild.is_finished() || !slot.is_ended();
        drop(stall);
        assert!(!went_on, "rebuilt with a report still to finish");

        assert!(rebuild.join().unwrap().unwrap());
        assert_eq!(awaiting(), 0);
        let given_up = delivery.given_up.records.lock();
        let mut settled: Vec<String> = given_up
            .iter()
            .map(|record| String::from_utf8_lossy(&record.payload).into_owned())
            .collect();
        settled.sort_by_key(|record| record.parse::<u32>().ok());
        assert_eq!(settled, records);
    }
}
