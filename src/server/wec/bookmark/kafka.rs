// Project:   dfe-receiver
// File:      src/server/wec/bookmark/kafka.rs
// Purpose:   Keep the bookmarks of Windows hosts in a compacted topic
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A compacted topic that every replica reads whole.
//!
//! Every record is in partition 0, so all replicas read one order, whatever number
//! of partitions the topic has or is given.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use parking_lot::Mutex;
use rdkafka::admin::{AdminClient, AdminOptions, ResourceSpecifier};
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{DeliveryResult, Message};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _, ProducerContext};
use rdkafka::{ClientContext, Offset, TopicPartitionList};
use scalo::transport::KafkaConfig;
use scalo::transport::kafka::producer_client_config;
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, timeout};
use tokio_util::task::AbortOnDropHandle;
use tracing::debug;

use super::queue::{Queued, Sink};
use super::{Key, Value, Write, damaged, kept, text};
use crate::config::wec::WecBookmarks;
use crate::server::wec::position::Positions;
use crate::sink::kafka::brokers::{self, BROKERS, Watched};

/// Where every record is.
const PARTITION: i32 = 0;
/// How long one read may take, inside the 20 s a host's request waits.
const READ_WITHIN: Duration = Duration::from_secs(15);
/// How long a broker may take to say where the partition ends.
const ASK_WITHIN: Duration = Duration::from_secs(5);
/// How long a reader may bring nothing while there is more, once it has been at the
/// end and before.
const STALLED: (Duration, Duration) = (Duration::from_secs(3), Duration::from_secs(10));
/// How long a replica may go without asking where the partition ends. In a longer
/// time the topic could be made again and filled past what was read.
const UNASKED: Duration = Duration::from_mins(1);
/// How often the topic's settings are looked at again.
const CHECK_EVERY: Duration = Duration::from_hours(1);
/// The least a removal has to stay in the topic, in milliseconds.
const REMOVALS_MS: i64 = 24 * 3_600_000;
/// The settings of the producer that say how to reach the brokers.
const CONNECTION: [&str; 7] = [
    "bootstrap.",
    "metadata.broker.list",
    "client.",
    "security.",
    "sasl.",
    "ssl.",
    "enable.ssl.",
];

/// A topic of records.
pub struct Topic {
    name: String,
    deployment: String,
    positions: Arc<Mutex<Positions>>,
    /// Writes, and asks where the partition ends. A broker answers one connection in
    /// order, so the reader's would hold the question up for half a second.
    producer: Arc<BaseProducer<Reports>>,
    connection: ClientConfig,
    reads: tokio::sync::Mutex<Reads>,
    /// Reads begun, which number them.
    begun: AtomicU64,
}

/// Tells each write what became of it.
struct Reports;

impl ClientContext for Reports {
    fn log(&self, level: RDKafkaLogLevel, facility: &str, message: &str) {
        brokers::log(level, facility, message);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        BROKERS.error(&error, reason);
    }
}

impl ProducerContext for Reports {
    type DeliveryOpaque = Box<oneshot::Sender<Result<(), String>>>;

    fn delivery(&self, sent: &DeliveryResult<'_>, tell: Self::DeliveryOpaque) {
        let sent = sent.as_ref().map(drop).map_err(|(e, _)| text(e));
        // Nobody waits for it once the store is dropped.
        let _ = tell.send(sent);
    }
}

struct Reads {
    reader: Option<Reader>,
    /// The last read that ended, and what came of it.
    done: (u64, Result<(), String>),
    /// When the topic's settings were last looked at.
    checked: Option<Instant>,
    /// When a broker last said where the partition ends.
    asked: Instant,
}

/// A client whose threads are waited for as it's dropped, which is done where
/// nothing else waits.
struct Apart<T: Send + 'static>(Option<T>);

impl<T: Send + 'static> Apart<T> {
    const fn new(client: T) -> Self {
        Self(Some(client))
    }
}

impl<T: Send + 'static> Drop for Apart<T> {
    fn drop(&mut self) {
        let client = self.0.take();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(move || drop(client));
        }
    }
}

/// A consumer of the partition.
struct Reader {
    /// The offset everything before has been read to.
    read: watch::Receiver<i64>,
    /// What it has read, until it has once been at the end.
    first: Arc<Mutex<Option<Positions>>>,
    _follows: AbortOnDropHandle<()>,
}

impl Topic {
    /// The store `bookmarks` names on the brokers of `config`, whose records go to
    /// `positions`.
    ///
    /// # Errors
    ///
    /// What librdkafka refuses of `config`.
    pub fn open(
        config: &KafkaConfig,
        bookmarks: &WecBookmarks,
        positions: Arc<Mutex<Positions>>,
    ) -> Result<Queued<Self>, String> {
        Self::new(config, bookmarks, positions).map(Queued::new)
    }

    fn new(
        config: &KafkaConfig,
        bookmarks: &WecBookmarks,
        positions: Arc<Mutex<Positions>>,
    ) -> Result<Self, String> {
        let mut client = producer_client_config(config, &[]).map_err(text)?;
        let mut connection = ClientConfig::new();
        for (key, value) in client.config_map() {
            // A follower near this rack can be behind the end its leader gave.
            if CONNECTION.iter().any(|own| key.starts_with(own)) && key != "client.rack" {
                connection.set(key, value);
            }
        }
        // Ours go on last, over any override. A topic made by a broker's defaults
        // would forget bookmarks.
        client
            .set("allow.auto.create.topics", "false")
            .set("acks", "all")
            .set("request.required.acks", "all");
        for own in ["transactional.id", "isolation.level"] {
            client.remove(own);
        }
        let producer = client.create_with_context(Reports).map_err(text)?;
        let producer: Arc<BaseProducer<_>> = Arc::new(producer);
        let own = Arc::downgrade(&producer);
        let poll = move || {
            while let Some(own) = own.upgrade() {
                own.poll(Duration::from_millis(100));
            }
        };
        let thread = std::thread::Builder::new().name("wec-bookmarks".to_owned());
        thread.spawn(poll).map_err(text)?;
        Ok(Self {
            name: bookmarks.kafka.topic.clone(),
            deployment: bookmarks.deployment.clone(),
            positions,
            producer,
            connection,
            reads: tokio::sync::Mutex::new(Reads {
                reader: None,
                done: (0, Ok(())),
                checked: None,
                asked: Instant::now(),
            }),
            begun: AtomicU64::new(0),
        })
    }

    /// Read everything the topic holds at this moment. A topic that isn't the one
    /// read so far is read again from its start.
    async fn read(&self, reads: &mut Reads) -> Result<(), String> {
        let Reads {
            reader,
            checked,
            asked,
            ..
        } = reads;
        // Before the end is asked for, because the reader goes on meanwhile.
        let has_been = |own: &Reader| own.first.lock().is_none();
        let before = reader.as_ref();
        let before = before.map(|own| (*own.read.borrow(), has_been(own)));
        let has_stopped = reader
            .as_ref()
            .is_some_and(|own| own.read.has_changed().is_err());
        let ends = self.ends().await;
        let is_gone = matches!(
            ends.as_ref().map_err(KafkaError::rdkafka_error_code),
            Err(Some(
                RDKafkaErrorCode::UnknownTopicOrPartition
                    | RDKafkaErrorCode::UnknownTopic
                    | RDKafkaErrorCode::UnknownPartition
            ))
        );
        let is_new = |(low, high): &(i64, i64)| {
            before.is_some_and(|(read, has_been)| read > *high || has_been && read < *low)
        };
        let is_new = ends.as_ref().is_ok_and(is_new);
        if is_gone || is_new || has_stopped || asked.elapsed() > UNASKED {
            *reader = None;
        }
        // Another topic of its name has settings of its own.
        if reader.is_none() || checked.is_none_or(|at| at.elapsed() >= CHECK_EVERY) {
            self.check().await?;
            *checked = Some(Instant::now());
        }
        let (_, end) = ends.map_err(text)?;
        *asked = Instant::now();
        let own = match reader {
            Some(own) => own,
            None => reader.insert(self.reader(end)?),
        };
        let limit = if has_been(own) { STALLED.0 } else { STALLED.1 };
        while *own.read.borrow_and_update() < end {
            let moves = timeout(limit, own.read.changed()).await;
            if !matches!(moves, Ok(Ok(()))) {
                *reader = None;
                return Err("its reader stopped, and starts again".to_owned());
            }
        }
        Ok(())
    }

    /// Start reading the partition, which ends at `end`, from its start.
    fn reader(&self, end: i64) -> Result<Reader, String> {
        let mut client = self.connection.clone();
        client
            // librdkafka needs a group, and this one is never joined.
            .set("group.id", "dfe-receiver-bookmarks")
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .set("auto.offset.reset", "earliest")
            .set("isolation.level", "read_committed")
            .set("allow.auto.create.topics", "false")
            .set("queued.max.messages.kbytes", "8192");
        let consumer: StreamConsumer<Watched> =
            client.create_with_context(Watched).map_err(text)?;
        let mut own = TopicPartitionList::new();
        own.add_partition_offset(&self.name, PARTITION, Offset::Beginning)
            .map_err(text)?;
        consumer.assign(&own).map_err(text)?;
        let (to, read) = watch::channel(0);
        let first = Arc::new(Mutex::new(Some(Positions::default())));
        let follow = Follow {
            deployment: self.deployment.clone(),
            first: Arc::clone(&first),
            positions: Arc::clone(&self.positions),
            end,
            to,
        };
        Ok(Reader {
            read,
            first,
            _follows: AbortOnDropHandle::new(tokio::spawn(follow.run(Apart::new(consumer)))),
        })
    }

    /// The first offset in the partition, and where it ends at this moment.
    async fn ends(&self) -> Result<(i64, i64), KafkaError> {
        let (producer, name) = (Arc::clone(&self.producer), self.name.clone());
        let ask = move || {
            let client = producer.client();
            let ends = client.fetch_watermarks(&name, PARTITION, ASK_WITHIN)?;
            BROKERS.answered();
            Ok(ends)
        };
        let ends = tokio::task::spawn_blocking(ask).await;
        ends.unwrap_or(Err(KafkaError::Canceled))
    }

    /// Whether the topic keeps what it's given.
    async fn check(&self) -> Result<(), String> {
        let missing = "there is no such topic. dfe-engine creates it";
        let (producer, name) = (Arc::clone(&self.producer), self.name.clone());
        let connection = self.connection.clone();
        let open = move || {
            let client = producer.client();
            let all = client
                .fetch_metadata(Some(&name), ASK_WITHIN)
                .map_err(text)?;
            let topic = all.topics().first().filter(|own| own.error().is_none());
            let mut partitions = topic.ok_or(missing)?.partitions().iter();
            let own = partitions.find(|own| own.id() == PARTITION);
            let replicas = own.ok_or(missing)?.replicas().len();
            // The admin client's own thread panics where a system has none to give.
            let thread = std::thread::Builder::new().spawn(|| {});
            let _ = thread.map_err(text)?.join();
            let admin: AdminClient<_> = connection.create_with_context(Watched).map_err(text)?;
            Ok::<_, String>((Apart::new(admin), replicas))
        };
        let open = tokio::task::spawn_blocking(open).await.map_err(text)?;
        let (admin, replicas) = open?;
        let topic = [ResourceSpecifier::Topic(&self.name)];
        let options = AdminOptions::new().request_timeout(Some(ASK_WITHIN));
        let admin = admin.0.as_ref().ok_or(missing)?;
        let settings = admin.describe_configs(&topic, &options).await;
        let settings = settings.map_err(text)?.pop().ok_or(missing)?;
        let settings = settings.map_err(text)?;
        let setting = |name: &str| {
            let own = settings.get(name).and_then(|own| own.value.as_deref());
            own.unwrap_or_default()
        };
        fits(setting, replicas)
    }
}

/// Whether a topic of `replicas`, with the settings `setting` looks up, keeps what it's
/// given.
fn fits<'a>(setting: impl Fn(&str) -> &'a str, replicas: usize) -> Result<(), String> {
    let policy = setting("cleanup.policy");
    if policy != "compact" {
        return Err(format!("set its cleanup.policy to compact, not {policy}"));
    }
    let number = |name| setting(name).parse::<i64>().unwrap_or(0);
    // Redpanda never takes a removal out where it's negative.
    if (0..REMOVALS_MS).contains(&number("delete.retention.ms")) {
        return Err(format!(
            "set its delete.retention.ms to {REMOVALS_MS} or more"
        ));
    }
    let needs = number("min.insync.replicas");
    if i64::try_from(replicas).unwrap_or(i64::MAX) < needs {
        return Err(format!(
            "give partition {PARTITION} {needs} replicas, its min.insync.replicas, where it \
             has {replicas}"
        ));
    }
    Ok(())
}

impl Sink for Topic {
    async fn keep(
        &self,
        waiting: impl Fn() -> Vec<Write> + Send + Sync,
        write: impl Fn(Vec<Write>) + Send + Sync,
    ) -> Result<(), String> {
        let asked = self.begun.load(Ordering::Acquire);
        // Held over the read, so whoever comes meanwhile shares the next one.
        let mut reads = self.reads.lock().await;
        if reads.done.0 > asked {
            return reads.done.1.clone();
        }
        let number = self.begun.fetch_add(1, Ordering::AcqRel) + 1;
        let read = timeout(READ_WITHIN, self.read(&mut reads)).await;
        let read = read.unwrap_or_else(|_| Err("reading to its end took too long".to_owned()));
        let read = read.map_err(|e| format!("bookmarks.kafka.topic {}: {e}", self.name));
        reads.done = (number, read.clone());
        read?;
        let mut first = reads.reader.as_ref().map(|own| own.first.lock());
        let new = first.as_mut().and_then(|own| own.take());
        let mut positions = self.positions.lock();
        if let Some(new) = new {
            *positions = new;
            write(positions.read_again(Timestamp::now(), &waiting()));
        }
        write(positions.repairs());
        Ok(())
    }

    async fn put(&self, key: &Key, value: Option<&Value>) -> Result<(), String> {
        if self.positions.lock().is_back(key, value) {
            return Ok(());
        }
        let key = serde_json::to_vec(&(&self.deployment, key)).map_err(text)?;
        let value = kept(value).map(serde_json::to_vec);
        let value = value.transpose().map_err(text)?;
        let (tell, told) = oneshot::channel();
        let mut record = BaseRecord::with_opaque_to(&self.name, Box::new(tell))
            .partition(PARTITION)
            .key(&key);
        record.payload = value.as_ref();
        self.producer.send(record).map_err(|(e, _)| text(e))?;
        told.await.map_err(text)?
    }
}

/// Gives the positions every record of `deployment` as it comes.
struct Follow {
    deployment: String,
    /// Where they go until the reader has been at the end.
    first: Arc<Mutex<Option<Positions>>>,
    positions: Arc<Mutex<Positions>>,
    /// Where the partition ended before the first fetch.
    end: i64,
    to: watch::Sender<i64>,
}

impl Follow {
    async fn run(self, consumer: Apart<StreamConsumer<Watched>>) {
        let Some(consumer) = &consumer.0 else { return };
        loop {
            tokio::task::consume_budget().await;
            match consumer.recv().await {
                // Offsets go back only in another topic, or one that was cut.
                Ok(record) if record.offset() < *self.to.borrow() => return,
                Ok(record) => {
                    self.take(&record);
                    self.to.send_replace(record.offset() + 1);
                }
                // The last records before the end can be gone. It doesn't say which end,
                // so only one from before the first fetch is known to be passed.
                Err(KafkaError::PartitionEOF(_)) => {
                    let is_behind = |read: &mut i64| {
                        let is_behind = *read < self.end;
                        *read = self.end.max(*read);
                        is_behind
                    };
                    self.to.send_if_modified(is_behind);
                }
                // librdkafka goes on trying, and a read that waits says so.
                Err(error) => debug!(%error, "wec: reading the bookmark topic"),
            }
        }
    }

    fn take(&self, record: &impl Message) {
        let key = record.key().unwrap_or_default();
        let key = serde_json::from_slice::<(String, Key)>(key).ok();
        let value = record.payload().map(serde_json::from_slice::<Value>);
        match key.zip(value.transpose().ok()) {
            Some(((own, key), value)) if own == self.deployment => {
                // Held over both, so none goes to positions about to be replaced.
                match &mut *self.first.lock() {
                    Some(first) => first.read(&key, value.as_ref()),
                    None => self.positions.lock().read(&key, value.as_ref()),
                }
            }
            Some(_) => {}
            None => damaged(&format_args!("{}/{}", record.partition(), record.offset())),
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use rdkafka::admin::{AlterConfig, NewPartitions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::producer::{FutureProducer, FutureRecord};
    use rdkafka::util::Timeout;
    use scalo::deployment::test_support::shared_service::Suite;
    use scalo::transport::kafka::test_support::{KAFKA_PORT, require_docker, shared_kafka};

    use super::super::tests::{keeps, replica};
    use super::*;
    use crate::config::wec::WecBookmarkTopic;
    use crate::server::wec::bookmark::Store as _;

    const SUITE: Suite = Suite {
        repo: "dfe-receiver",
        manifest_dir: env!("CARGO_MANIFEST_DIR"),
        tmp_dir: option_env!("CARGO_TARGET_TMPDIR"),
    };
    const GOOD: [(&str, &str); 1] = [("cleanup.policy", "compact")];

    /// A topic on the run's broker.
    struct Site {
        config: KafkaConfig,
        client: ClientConfig,
        topic: String,
    }

    impl Site {
        /// `None` where there is no Docker outside CI.
        async fn new(topic: &str) -> Option<Self> {
            if !require_docker() {
                return None;
            }
            let brokers = shared_kafka(SUITE).await.addr(KAFKA_PORT);
            let mut client = ClientConfig::new();
            client.set("bootstrap.servers", &brokers);
            Some(Self {
                config: KafkaConfig {
                    brokers: vec![brokers],
                    ..KafkaConfig::default()
                },
                client,
                topic: format!("{topic}-{}_bookmarks", std::process::id()),
            })
        }

        fn admin(&self) -> AdminClient<DefaultClientContext> {
            self.client.create().unwrap()
        }

        async fn create(&self, settings: &[(&str, &str)]) {
            let mut topic = NewTopic::new(&self.topic, 3, TopicReplication::Fixed(1));
            for (name, value) in settings {
                topic = topic.set(name, value);
            }
            let admin = self.admin();
            let made = admin.create_topics([&topic], &AdminOptions::new());
            made.await.unwrap().remove(0).unwrap();
        }

        async fn set(&self, name: &str, value: &str) {
            let topic = AlterConfig::new(ResourceSpecifier::Topic(&self.topic)).set(name, value);
            let admin = self.admin();
            let set = admin.alter_configs([&topic], &AdminOptions::new());
            set.await.unwrap().remove(0).unwrap();
        }

        async fn delete(&self) {
            let admin = self.admin();
            let gone = admin.delete_topics(&[&self.topic], &AdminOptions::new());
            gone.await.unwrap().remove(0).unwrap();
        }

        fn open(&self, deployment: &str, positions: Arc<Mutex<Positions>>) -> Queued<Topic> {
            let bookmarks = self.bookmarks(deployment);
            Topic::open(&self.config, &bookmarks, positions).unwrap()
        }

        fn topic(&self) -> Topic {
            let bookmarks = self.bookmarks("acme-prod");
            Topic::new(&self.config, &bookmarks, Arc::default()).unwrap()
        }

        fn bookmarks(&self, deployment: &str) -> WecBookmarks {
            WecBookmarks {
                deployment: deployment.to_owned(),
                kafka: WecBookmarkTopic {
                    topic: self.topic.clone(),
                },
                ..WecBookmarks::default()
            }
        }
    }

    /// The tests' broker takes no negative time, and Redpanda does.
    #[test]
    fn removals_stay_a_day_or_for_good() {
        for (keeps, is_fit) in [
            ("-1", true),
            ("86400000", true),
            ("86399999", false),
            ("0", false),
            ("", false),
        ] {
            let setting = |name: &str| match name {
                "cleanup.policy" => "compact",
                "delete.retention.ms" => keeps,
                _ => "1",
            };
            assert_eq!(fits(setting, 1).is_ok(), is_fit, "{keeps:?}");
        }
    }

    #[tokio::test]
    async fn a_topic_keeps_the_contract() {
        let Some(site) = Site::new("contract").await else {
            return;
        };
        site.create(&GOOD).await;
        keeps(|deployment, positions| site.open(deployment, positions)).await;
    }

    /// What one replica stored is there for the next request to another.
    #[tokio::test]
    async fn a_read_has_what_another_replica_stored() {
        let Some(site) = Site::new("two").await else {
            return;
        };
        site.create(&GOOD).await;
        let [one, two] = [(); 2].map(|()| replica(|positions| site.open("acme-prod", positions)));
        one.reads().await;
        two.reads().await;
        let rest = async {
            for number in 1..u64::MAX {
                one.stores("busy", number).await;
            }
        };
        let own = async {
            for number in 1..=200 {
                one.stores("srv1", number).await;
                let read = || two.store.read();
                tokio::try_join!(read(), read(), read()).unwrap();
                assert_eq!(two.number("srv1"), number);
            }
        };
        tokio::select! {
            () = rest => {}
            () = own => {}
        }
    }

    /// A topic that would forget something is refused until it's put right.
    #[tokio::test]
    async fn a_topic_that_forgets_is_refused() {
        let Some(mut site) = Site::new("settings").await else {
            return;
        };
        // None of these makes the topic, or stops it being read.
        for (key, value) in [
            ("allow.auto.create.topics", "true"),
            ("transactional.id", "acme"),
            ("isolation.level", "read_uncommitted"),
            ("acks", "0"),
        ] {
            let overrides = &mut site.config.librdkafka_overrides;
            overrides.insert(key.to_owned(), value.to_owned());
        }
        let missing = "no such topic";
        let made = site.topic().keep(Vec::new, drop).await;
        assert!(made.unwrap_err().contains(missing));
        // A broker takes a moment to tell of a topic, and of its settings.
        let reads = async |says: &str| {
            let since = Instant::now();
            loop {
                let read = site.topic().keep(Vec::new, drop).await;
                let error = read.err().unwrap_or_default();
                if error.contains(says) && error.is_empty() == says.is_empty() {
                    return;
                }
                assert!(since.elapsed() < READ_WITHIN, "{says:?}: {error}");
            }
        };
        let cases: [(&[(&str, &str)], &str); 4] = [
            (&[("cleanup.policy", "delete")], "cleanup.policy to compact"),
            (
                &[("cleanup.policy", "compact,delete")],
                "cleanup.policy to compact",
            ),
            (
                &[GOOD[0], ("delete.retention.ms", "60000")],
                "delete.retention.ms",
            ),
            (&[GOOD[0], ("min.insync.replicas", "2")], "2 replicas"),
        ];
        for (settings, says) in cases {
            site.create(settings).await;
            reads(says).await;
            site.delete().await;
        }
        site.create(&GOOD).await;
        reads("").await;
    }

    /// A topic made again under a reader is read from its start, and takes writes.
    #[tokio::test]
    async fn a_topic_made_again_is_read_again() {
        let Some(site) = Site::new("again").await else {
            return;
        };
        site.create(&GOOD).await;
        let one = replica(|positions| site.open("acme-prod", positions));
        one.reads().await;
        for host in 0..30 {
            one.stores(&format!("srv{host}"), 5).await;
        }
        one.reads().await;
        // With fewer records than it had, and with more.
        for (number, count) in [(9, 1), (8, 60)] {
            site.delete().await;
            while one.store.read().await.is_ok() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            site.create(&GOOD).await;
            let two = replica(|positions| site.open("acme-prod", positions));
            two.reads().await;
            assert_eq!(two.number("srv1"), 0);
            for _ in 0..count {
                two.stores("srv2", number).await;
            }
            one.reads().await;
            assert_eq!((one.number("srv1"), one.number("srv2")), (0, number));
        }
    }

    /// A topic given more partitions goes on as it was.
    #[tokio::test]
    async fn a_topic_with_more_partitions_is_the_same_topic() {
        let Some(site) = Site::new("more").await else {
            return;
        };
        site.create(&GOOD).await;
        let [one, two] = [(); 2].map(|()| replica(|positions| site.open("acme-prod", positions)));
        one.reads().await;
        one.stores("srv1", 5).await;
        let admin = site.admin();
        let more = NewPartitions::new(&site.topic, 6);
        let more = admin.create_partitions([&more], &AdminOptions::new());
        more.await.unwrap().remove(0).unwrap();
        for host in 0..30 {
            one.stores(&format!("srv{host}"), 7).await;
            two.reads().await;
            assert_eq!(two.number(&format!("srv{host}")), 7);
        }
    }

    /// A partition can end past the last record there is to read.
    #[tokio::test]
    async fn an_end_with_no_record_before_it_is_reached() {
        const WITHIN: Timeout = Timeout::After(Duration::from_secs(20));
        let Some(site) = Site::new("marker").await else {
            return;
        };
        site.create(&GOOD).await;
        let one = replica(|positions| site.open("acme-prod", positions));
        one.reads().await;
        one.stores("srv1", 5).await;
        one.reads().await;
        let (mut client, topic) = (site.client.clone(), site.topic.clone());
        let abort = move || {
            client.set("transactional.id", &topic);
            let producer: BaseProducer = client.create().unwrap();
            producer.init_transactions(WITHIN).unwrap();
            producer.begin_transaction().unwrap();
            let gone = BaseRecord::to(&topic).key("gone").payload("gone");
            producer.send(gone.partition(PARTITION)).unwrap();
            producer.flush(WITHIN).unwrap();
            producer.abort_transaction(WITHIN).unwrap();
        };
        tokio::task::spawn_blocking(abort).await.unwrap();
        // The broker marks the end of it later than it answers.
        let topic = site.topic();
        while topic.ends().await.unwrap().1 < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let since = Instant::now();
        one.reads().await;
        let took = since.elapsed();
        assert!((STALLED.0..STALLED.0 * 3).contains(&took), "{took:?}");
        one.stores("srv1", 6).await;
        assert_eq!(one.store.read().await, Ok(()));
        assert_eq!(one.number("srv1"), 6);
    }

    /// Records gone from before a partition's end don't hold a read up, and one
    /// that's damaged costs its own host alone.
    #[tokio::test]
    async fn a_hole_and_a_damaged_record_are_passed() {
        let Some(site) = Site::new("hole").await else {
            return;
        };
        site.create(&GOOD).await;
        let one = replica(|positions| site.open("acme-prod", positions));
        one.reads().await;
        for host in 0..30 {
            one.stores(&format!("srv{host}"), 5).await;
        }
        let mut all = TopicPartitionList::new();
        let (_, end) = site.topic().ends().await.unwrap();
        all.add_partition_offset(&site.topic, PARTITION, Offset::Offset(end))
            .unwrap();
        // A broker takes records out of no topic that is only compacted.
        site.set("cleanup.policy", "delete").await;
        let admin = site.admin();
        // It takes a moment to go by the new policy.
        let since = Instant::now();
        loop {
            let gone = admin.delete_records(&all, &AdminOptions::new()).await;
            let gone = gone.unwrap().elements_for_topic(&site.topic)[0].error();
            if gone.is_ok() {
                break;
            }
            assert!(since.elapsed() < READ_WITHIN, "{gone:?}");
        }
        site.set("cleanup.policy", "compact").await;
        let two = replica(|positions| site.open("acme-prod", positions));
        two.reads().await;
        assert_eq!(two.number("srv1"), 0);

        let producer: FutureProducer = site.client.create().unwrap();
        let bad = FutureRecord::to(&site.topic)
            .key("[\"acme-prod\",{\"Pos")
            .payload("x")
            .partition(PARTITION);
        producer.send(bad, Timeout::Never).await.unwrap();
        one.stores("srv1", 7).await;
        let three = replica(|positions| site.open("acme-prod", positions));
        three.reads().await;
        assert_eq!(three.number("srv1"), 7);
    }
}
