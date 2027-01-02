# dfe-receiver metrics

The receiver serves Prometheus metrics on its metrics listener (`metrics.address`, default `0.0.0.0:9090`) at `/metrics`. Names are bare unless scalo's `metrics.namespace` sets a prefix, and it is empty by default, so a scrape tells services apart by its `job` label. `dfe-receiver metrics-manifest` prints every registered series with its type, labels and description. scalo serves process and container gauges and a few DLQ counters as well, which the manifest does not list ([scalo-rs#137](https://github.com/hyperi-io/scalo-rs/issues/137)).

## Requests and records

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `receiver_requests_total` | Counter | `transport` | Requests received |
| `receiver_requests_success_total` / `receiver_requests_error_total` | Counter | `transport` | Requests answered as taken, and as not |
| `receiver_request_duration_seconds` | Histogram | `transport` | Time from receipt to the answer |
| `receiver_bytes_received_total` | Counter | `transport` | Bytes received. OTLP on both ports counts each request body as sent, before it is decompressed |
| `receiver_active_connections` | Gauge | `transport` | Open inbound connections |
| `receiver_messages_waiting` | Gauge | `transport` | GELF and Fluent Forward messages read whole, one-way UDP batches and Kafka blocks, that wait for memory ([hardening.md](hardening.md)) |
| `receiver_connections_closed_total` | Counter | `transport`, `reason` | Connections closed for a limit: `over_limit`, `no_first_byte`, `frame_timeout`, `write_timeout`, `idle`, and on Windows event collection `not_signed_in` (too many connections with no host yet) and `host_connections` (a ninth for one host) |
| `receiver_autoparse_hits_total` | Counter | `transport`, `format` | Records [autoparse](protocols.md#autoparse) sent as the fields of the format that took them |
| `receiver_autoparse_misses_total` | Counter | `transport` | Records autoparse offered that no format took, sent as they came |
| `receiver_parse_failures_total` | Counter | `transport` | Bodies and frames a protocol decoder could not read, a Fluent Forward entry that isn't a time and a map, an XML `/ingest` body the reader refuses, and a syslog message `syslog.message_xml` could not read. An HTTP body or Fluent Forward message over a size limit counts on `receiver_body_size_rejected_total` instead |
| `receiver_empty_decodes_total` | Counter | `transport` | Non-empty bodies that decoded to no records, answered as accepted |
| `receiver_lossy_decodes_total` | Counter | `transport` | Syslog messages and Fluent Forward records kept with invalid UTF-8 replaced by U+FFFD |
| `receiver_validation_failures_total` | Counter | `reason` | Records refused by validation: `invalid_json`, `missing_field`, `nesting_too_deep`, `not_an_object` |
| `receiver_auth_failures_total` | Counter | `reason` | Refused credentials |
| `receiver_request_timeouts_total`, `receiver_body_size_rejected_total` | Counter | `transport` | 408s and 413s, the second with gRPC messages over their size limit, batches over scalo's protocol past an entry or memory limit, and Fluent Forward messages over a size, entry or memory limit. An OTLP export counts on `transport_message_too_large_total` instead |
| `transport_message_too_large_total` | Counter | `transport`, `reason` | OTLP exports over a limit: `body_bytes` for the size limit, `records` for 100,000 records, `entries` for the repeated entries in one export, `in_flight_bytes` for `server.max_request_memory` |
| `backpressure_events_total` | Counter | | Requests and frames told to retry, and each try of a message that waits for room |
| `receiver_rate_limited_total` | Counter | `transport` | 429s from `server.rate_limit` |
| `receiver_ip_filter_rejected_total` | Counter | `transport` | Connections and datagrams the IP filter refused. One-way UDP's are on `transport_dropped_total{transport="udp",reason="ip_filter"}` |
| `receiver_unsupported_encoding_total` | Counter | `transport` | 415s for a `Content-Encoding` or media type the receiver does not read, and gRPC calls in an encoding other than gzip, or zstd on OTLP |
| `receiver_tls_handshake_failures_total` | Counter | | Handshakes that failed or timed out |
| `receiver_header_replaced_total` | Counter | `path` | Records whose `_timestamp_received`, `_source` or `_org_id` a sender wrote and the receiver replaced: `swap` where only the time was swapped in place, `parse` where the record was read for every key first |
| `receiver_records_dropped_total` | Counter | `transport`, `reason` | Records dropped with no way to tell the sender: `unavailable` (the pipeline couldn't take a UDP record, or a GELF or Fluent Forward message or a one-way UDP record had no room in memory), `filtered` (a one-way UDP record a filter dead-letters, with no dead-letter queue), `rejected` (it can never be taken, or read), `shutdown`, `oversize`, `kernel`, `incomplete` (part of a frame in hand when a syslog TCP, GELF or Fluent Forward connection ended), `queue_full` (a syslog UDP read that didn't fit in `syslog.udp_queue_size`) |
| `udp_messages_total` | Counter | `outcome` | [One-way UDP](one-way-udp.md) messages: `received`, `repaired`, `incomplete`, `lost`, `refused` or `corrupt` |
| `udp_records_lost_total` | Counter | | Records in one-way UDP messages that didn't arrive |
| `udp_sessions` | Gauge | | One-way UDP senders now |
| `udp_sessions_ended_total` | Counter | `tail` | One-way UDP senders that ended: `known` where the last heartbeat heard covers every message seen, `unknown` where it doesn't. A message lost along with every heartbeat after it goes unseen either way |
| `udp_sessions_joined_late_total` | Counter | | One-way UDP senders already under way when first heard |
| `transport_dropped_total` | Counter | `transport`, `reason` | One-way UDP packets (`transport="udp"`) turned away: `kernel`, `ip_filter`, `version`, `crc`, `malformed`, `too_large`, `mismatch`, `repeat`, `late` or `sessions_full` |
| `records_received_total` | Counter | | Records, counted once when a listener first offers each to the pipeline |
| `records_processed_total` / `records_delivered_total` | Counter | | Records the pipeline took |
| `records_error_total` | Counter | | Records refused for good |
| `usage_ingested_bytes_total` | Counter | `org_id` | Payload bytes accepted, by the org each record was stamped with |
| `rules_hits_total`, `rules_clamped_total` | Counter | `rule_set`, `rule` | Rows that set a target, and clamped values the binding's default replaced |
| `receiver_source_org_id_stripped_total` | Counter | | Records with a sender-supplied `_org_id` removed under `routing.source_org_id: disallow` (the default) |
| `receiver_original_stripped_total` | Counter | | Records with the `event.original` and `log.original` copy of the raw line removed because `message` holds the same text. One that says anything else stays, and so does one in a record tagged `preserve_original_event` |

## Kafka

Enqueue and delivery are separate counts. librdkafka takes a record into its queue first and a broker answers for it later, so a record can be enqueued and never delivered -- the delivery counters are the ones that say a broker holds it.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `receiver_kafka_sends_total` | Counter | | Messages librdkafka queued |
| `receiver_kafka_send_duration_seconds` | Histogram | | Time to queue one send |
| `receiver_kafka_bytes_sent_total` | Counter | | Bytes queued to Kafka |
| `receiver_kafka_send_errors_total` | Counter | | Messages librdkafka refused to queue |
| `receiver_kafka_delivered_total` | Counter | | Messages a broker acknowledged |
| `receiver_kafka_delivery_failures_total` | Counter | `reason` | Messages no broker confirmed, by librdkafka error code. A timed-out message may still have been written |
| `receiver_kafka_resends_total` | Counter | | Messages answered at enqueue that librdkafka gave up on with a message timeout, a topic the cluster does not serve, an authorisation failure or a fatal error that ended the producer, queued again |
| `transport_producer_rebuilds_total` | Counter | `transport` | Kafka producers rebuilt after a fatal error ended them (scalo's series, which the sink counts in) |
| `records_dlq_total` | Counter | | Messages sent to the DLQ (scalo emits this one) |
| `dlq_backend_start_failures_total` | Counter | `backend` | DLQ backends that failed to start (scalo emits this one). The receiver runs on with the others. It doesn't start when files are the only backend and the file can't be opened |
| `receiver_records_rejected_total` | Counter | `outcome` | Records a destination can never take (over its size ceiling), on any sink: `dead_lettered`, `dropped` when no DLQ is configured or no DLQ backend can hold the entry (counted in `pipeline_dead_letters_dropped_total{reason}` as well), or `dlq_refused` when the DLQ did not confirm the write, so the record stays buffered or its sender is told to retry |
| `receiver_messages_spilled_total` / `receiver_messages_drained_total` | Counter | | Records a destination's buffer held back, in memory or on disk, and those since sent on |
| `receiver_spool_available` | Gauge | `spool` | With spillover on, `1` when the disk spool opened at startup and `0` when it did not, logged at ERROR with the path and the cause. At `0` that buffer runs in memory until a restart opens the spool. `spool` is `kafka` or `grpc/<destination>` |

## gRPC destinations

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `receiver_destination_send_failures_total` | Counter | `reason` | Records a gRPC destination did not take: `unavailable` (down, refusing connections, busy or past its deadline) or `failed` (it answered with an error). Both are retried, and each class logs at most once per 10 s per destination |
| `receiver_destination_build_failures_total` | Counter | | Destinations a config reload asked for with a sender that failed to build, logged at ERROR with the reason. Their records are answered unavailable until a reload builds the sender |
| `receiver_retired_records_total` | Counter | `outcome` | Records held by a destination a config reload retired: `sent` to it, `dead_lettered`, `spooled` (left in its disk spool), or `dropped` (no DLQ backend could hold the entry, or shutdown came first) |

## Relay sites

What each remote site's blocks came to, and what the site says of itself ([relay.md](relay.md)). `site` is the id of the site's credential.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `receiver_relay_records_stored_total` | Counter | `site` | Records delivered, dead letters not included |
| `receiver_relay_records_dead_lettered_total` | Counter | `site`, `reason` | Records dead-lettered here, by central or a middle |
| `receiver_relay_site_dead_letters_total` | Counter | `site` | The site's own dead letters, now in central's |
| `receiver_relay_blocks_refused_total` | Counter | `site`, `reason` | Blocks refused whole, which the site keeps |
| `receiver_relay_last_stored_timestamp_seconds` | Gauge | `site` | Unix time the last confirmed block arrived |
| `receiver_relay_last_contact_timestamp_seconds` | Gauge | `site` | Unix time the site's token was last accepted, 0 until it is |
| `receiver_relay_site_oldest_record_seconds` | Gauge | `site` | Age of the oldest record waiting at the site |
| `receiver_relay_site_last_stored_timestamp_seconds` | Gauge | `site` | Unix time the site last had a block confirmed, by its own clock |
| `receiver_relay_site_queue_bytes` | Gauge | `site` | Bytes waiting in the site's queue |
| `receiver_relay_site_disk_free_bytes` | Gauge | `site` | Bytes the site's queue can still take, for its disk and `relay.max_disk_bytes` |
| `receiver_relay_site_set_aside_records` | Gauge | `site` | Records central refused or the site could not read back, kept apart from its queue |

Every relay credential in the config that no other `forwards` has a last contact from the start, or from the reload that adds it. One that is taken out reads NaN until central restarts. The last five gauges are the site's own words, so each appears once the site sends it.

A record is dead-lettered for one of these reasons:

- `invalid`: not a JSON object, nested too deep, or turned down by `validation`.
- `repeated_key`: a reserved field, such as `_org_id`, is there twice.
- `org_missing`, `source_missing`: no `_org_id` or `_source`, or one that isn't text.
- `not_allowed`: the pair isn't in the site's `writes`.
- `destination`: a destination turned it down for good.
- `bad_site`: it names a site that isn't in its sender's `forwards`, or its site headers can't be read.
- `loop`: more than 8 receivers have passed it on.
- `loop_ended`: a dead letter that more than 8 have passed on. A middle drops it and logs an error.

A block is refused for one of these:

- `not_stored`, `no_topic`: central had no room or time to store it, or Kafka doesn't have a record's topic.
- `no_count`, `bad_count`, `wrong_count`: `dfe-relay` is missing, isn't one whole number above zero, or doesn't match the records.
- `too_many`, `record_too_large`: over 100,000 records, or a record over 900 KiB.
- `cut_short`: an `/ingest` body with no last line feed.
- `broken_body`: a body that can't be read, an OTLP block over the size limit, or an OTLP log record whose body isn't a string or bytes.
- `not_logs`: OTLP traces. A site sends its records as logs.

## Windows event collection

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `receiver_wec_sign_ins_total` | Counter | `method`, `tls`, `key_exchange`, `signature` | Requests hosts signed in with, by `kerberos` or `certificate`, and what their connection agreed on. The TLS 1.2 exception can go once `sum(increase(receiver_wec_sign_ins_total{tls="1.2"}[30d]))` is 0 |
| `receiver_wec_sign_in_refused_total` | Counter | `method`, `reason` | Requests turned away. For all but an expired ticket the log says why once an hour for each host, or for each reason where no host has proved its name. A host asked for a ticket that brings none is counted a minute later |
| `receiver_wec_faults_total` | Counter | `fault` | Faults hosts were answered. To try again later: `no_room`, `not_confirmed`, `still_waiting`, `config_changed`, `event_refused`, `old_version`, `turned_off`, `connections`, `store`, `machines`. For good: `envelope_size`, `no_pull`, `not_understood`, `action`, `unreadable`, `denied` |
| `receiver_wec_unparsed_events_total` | Counter | `subscription` | Events with no `System` element that can be read, sent on as they came |
| `receiver_wec_characters_replaced_total` | Counter | | Characters XML forbids, replaced with U+FFFD |
| `receiver_wec_dropped_events_total` | Counter | `subscription` | Notices from hosts that they dropped an event, such as one too big for a message. Each notice counts one. A log line, at most one an hour for each host and subscription, has Windows' own running total where it sent one |
| `receiver_wec_host_certificates_expiring` | Gauge | | Hosts seen by this replica with a certificate that ends within 14 days |
| `receiver_wec_ca_expiry_seconds` | Gauge | `credential` | Seconds until the first of a row's CAs ends |
| `receiver_wec_kerberos_passwords_loaded` | Gauge | `credential` | 0 until the row's secret is read, 2 during a password change |
| `receiver_wec_kerberos_last_use_seconds` | Gauge | `credential`, `password` | Unix time the `current` or `previous` password last opened a ticket here |
| `receiver_wec_reload_failed` | Gauge | `credential` | 1 while a row's secret or CA files can't be read. What it had stays in use |
| `receiver_wec_hosts_silent` | Gauge | | Hosts not heard from for longer than `wec.silent_after` allows, 4 days where nothing names them. A host leaves this count after 14 days, or once `wec.bookmarks.expire_after_days` has passed where that is sooner. The count stays as it was while the bookmark store can't be read. On Kafka every replica counts them all, so take the highest |
| `receiver_wec_hosts_without_security` | Gauge | | Hosts heard from in the last day that have sent no Security event, a day or more after they were asked for them. The log names one an hour. On Kafka every replica counts them all, so take the highest |
| `receiver_wec_store_ready` | Gauge | | 1 while Windows event collection runs, its bookmark store can be read and every host's writes land. At 0, hosts that start or come back wait. The log says why at the first failure, then once an hour. It is 0 while collection hasn't started, and where `wec.enabled` is off. `/readyz` doesn't cover collection, so alert on this |
| `receiver_wec_bookmarks_damaged_total` | Counter | | Bookmark records that can't be read. The host sends events again. If the record said that a log began again, the host can miss that log's first events, up to the number stored before. On Kafka every replica counts each one, every time it reads the topic from its start |

## Delivery and scaling

`pipeline_delivery_guarantee{listener,guarantee,reason,source}` is 1 for what each listener gives the records of a source in `destinations.sources`, set by that source's weakest destination ([delivery.md](delivery.md)). The series with no `source` is for every other record. The `transport_ack_*` series are scalo's held answers by `transport`: `transport_ack_held` and `transport_ack_held_bytes` (gauges), `transport_ack_released_total{outcome}`, `transport_ack_refused_total{reason}` and `transport_ack_latency_seconds{outcome}`.

| Metric | Type | Description |
|--------|------|-------------|
| `scaling_pressure` | Gauge | Weighted scaling score (0-100), served at `/scaling/pressure` on the metrics port as well (scalo emits this one) |
| `scaling_memory_pressure` | Gauge | Memory the runtime guard counts, over its limit (0.0-1.0) |
| `scaling_circuit_open` | Gauge | 1 from the Kafka sink's circuit opening until a send succeeds and closes it, half open included, else 0 |

The score is scalo's `ScalingPressure`, refreshed once a second. Each `scaling.*` component adds its weight in proportion to value over saturation, capped at its full weight. An open Kafka circuit forces 0, since more replicas cannot help. Otherwise memory at or past `scaling.memory_gate_threshold` forces 100. The `queue_depth` component is the outbound backlog: the records each Kafka producer holds that no broker has confirmed yet, held answers' included, plus what every buffer and spool in front of a destination holds. The `spill` component is the records a buffer has held back and not yet sent on. `config.example.yaml` lists the components and what feeds each.

A DFE deployment scales on that score through dfe-keda-shim: dfe-infra adds a `metrics-api` trigger on it, target 70, beside the chart's CPU trigger.

## Series scalo serves for every service

| Family | What it covers |
|---|---|
| `transport_*` | Delivery by `transport`: `transport_sent_total`, `transport_send_errors_total`, `transport_backpressured_total`, `transport_refused_total`, `transport_healthy`, `transport_queue_size`, `transport_queue_capacity`, `transport_inflight`, `transport_send_duration_seconds` |
| `pipeline_*` | `pipeline_ready` (1 ready, 0 not), `pipeline_stall_seconds_total`, `pipeline_retries_total{stage}`, `pipeline_idle` |
| `spool_*` | The disk spool, with spillover on: `spool_bytes`, `spool_messages`, `spool_disk_available` and the rest |
| `worker_pool_*` | scalo's worker pool |
| flow | `flow_records_emitted_total{transport,mode}`, `flow_rate_limited_total{transport}`, `flow_template_evicted_total`, `flow_kernel_drops_total`, `transport_decode_err_total{transport,reason}`, `transport_drops_total{transport,reason}` |
| `tls_*` | Every TLS listener's handshakes and certificate reloads, and the client handshakes scalo makes over rustls, which Kafka's OpenSSL client isn't: `tls_handshakes_total{protocol,key_exchange,exception}`, `tls_client_handshakes_total{protocol,exception}`, `tls_tls12_handshakes_total{role,profile}`, `tls_handshake_failures_total{reason}`, `tls_certificate_reloads_total{result}`. `exception` is the TLS exception's name, or `none` |
| `process_*`, `container_*` | Resident and virtual memory, open file descriptors, start time, and the cgroup memory and CPU limits, not in the manifest |

## Alerts

```yaml
groups:
  - name: dfe-receiver-security
    rules:
      - alert: HighAuthFailureRate
        expr: sum(rate(receiver_auth_failures_total[5m])) > 100
        labels:
          severity: warning
      - alert: HighValidationFailureRate
        expr: sum(rate(receiver_validation_failures_total[5m])) > 50
        labels:
          severity: warning
      - alert: RequestTimeoutSpike
        expr: sum by (transport) (rate(receiver_request_timeouts_total[5m])) > 10
        labels:
          severity: info
      - alert: OversizeBodyProbe
        expr: sum by (transport) (rate({__name__=~"receiver_body_size_rejected_total|transport_message_too_large_total"}[5m])) > 10
        labels:
          severity: info
      - alert: IpFilterRejecting
        expr: >-
          sum by (transport) (
            rate(receiver_ip_filter_rejected_total[5m])
            or rate(transport_dropped_total{reason="ip_filter"}[5m])
          ) > 0
        for: 15m
        labels:
          severity: info
```

A refused credential is written as a `security` target event as well, at most one line per failure reason every 5 seconds, and the counter has every one.

| Condition | Query | Threshold |
|-------|-------|-----------|
| Error rate | `rate(transport_send_errors_total[5m]) / rate(transport_sent_total[5m])` | > 0.01 |
| Backpressure | `rate(transport_backpressured_total[5m])` | > 0 sustained |
| Queue saturation | `transport_queue_size / transport_queue_capacity` | > 0.8 |
| Not ready | `pipeline_ready == 0` | > 60s |
| Unconfirmed deliveries | `rate(receiver_kafka_delivery_failures_total[5m])` | > 0 sustained |
