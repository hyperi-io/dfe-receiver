# Records from Kafka

The receiver can read topics on a Kafka cluster, yours or a site's, and take each record as one JSON object, like a line of an NDJSON body on `/ingest`. Off by default. One receiver reads one cluster, and works as a site with `relay` on too.

```yaml
kafka:
  brokers: [dfe-kafka:9093]
  tls:
    enabled: true
routing:
  dlq:
    enabled: true
kafka_in:
  enabled: true
  kafka:
    brokers: [plant-kafka:9093]
    topics: [plant.alarms, plant.events]
    group: dfe-receiver
    security_protocol: sasl_ssl
    sasl_mechanism: SCRAM-SHA-512
    sasl_username: dfe-receiver
ingest_bindings:
  listeners:
    kafka_in:
      orgs: [plant]
```

The password is in the environment, as `DFE_RECEIVER_KAFKA_IN__KAFKA__SASL_PASSWORD`.

`kafka_in.kafka` takes scalo's Kafka keys, `tls` and `librdkafka_overrides` among them. A key scalo doesn't have stops the start. So do `auto_discover`, `enable_auto_commit`, `topic_pins` and a topic pattern: name each topic in full.

The org comes from the listener's binding, and the source from the record or the rules, as on `/ingest`. The Kafka key and headers aren't read.

A change under `kafka_in` needs a restart.

## When an offset is committed

An offset is committed once its record is stored by every destination, or confirmed in the dead letters. On a site, stored means in the disk queue. A record can arrive twice, after a restart or a stalled destination.

A record that can't be taken goes to the dead letters with the reason, so `routing.dlq.enabled` is required except on a site. While the dead letters can't take it, the listener waits and logs an error. A record that no dead letter queue can hold stops the input until the queue takes it. One dead-lettered to Kafka alone is cut to its first 512 KiB, and the input topic still has it whole.

## When something is down

- A destination: the listener offers the same block again until it's stored, and takes no more. It keeps its place in the consumer group.
- Memory or the pipeline is full: it stops taking, and starts again once there is room.
- The input cluster: the receiver stays ready and every other listener keeps taking. `transport:kafka` in the health report is unhealthy until a broker first answers, and reading starts by itself.
- A receiver: the others in the `group` take over its partitions.

## Topics it won't read

The receiver doesn't start, or take a reload, with an input topic it also writes to on the same brokers, dead letters included. Any topic that ends in `routing.topic_suffix` (`_land`) counts, because a record can name any source. Rename the input topic or change the suffix.

The same brokers means the same addresses. One cluster under two names isn't noticed.

## Memory

The block in hand counts toward the receiver's memory limit. What the Kafka client fetches ahead doesn't. It holds 16 MiB and can go over by one fetch, 16 MiB more, or larger where the topic is compressed, since it unpacks a fetch whole. `librdkafka_overrides` changes both, with `queued.max.messages.kbytes` and `fetch.max.bytes`.

## What to watch

- `receiver_requests_total{transport="kafka_in"}`: blocks taken, with the other `receiver_*` counters under the same label.
- `backpressure_events_total`: rises while a block waits for its destination.
- The consumer's own series, lag among them, carry `client_id="dfe-receiver-kafka-in"` unless `client_id` is set. Lag alone adds no replica.

[metrics.md](metrics.md) has every label.
