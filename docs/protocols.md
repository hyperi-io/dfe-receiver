# Protocol parsing

What the receiver parses out of each protocol, and the records it builds from them. How a record is then routed and answered is in [internals.md](internals.md).

## Where parsing happens

The receiver parses the transport layer of each protocol and emits JSON: for syslog the header (PRI, timestamp, host, app name), for Beats and HEC the envelope, for OTLP the framing. A syslog body goes in `message` with the parsed header fields beside it. OTLP records hold signal fields, a log's body as `body` (`Body` in `hyperdx` mode), and the JSON transports keep the sender's fields.

Parsing a message body (grok, dissect, a pipeline) is the transforms' job, apart from the opt-in format detection in [Autoparse](#autoparse). They read `message` plus the header fields.

Raw capture (`raw_capture.enabled`, default `false`) keeps the source's raw form in `_raw`, for syslog, HEC `/raw` and flow. It roughly doubles each record it applies to, so it is an operator fallback for a single source and never the normal input to a transform. A record parsed wrongly here is fixed in the receiver, not by turning capture on downstream. See [Raw payload retention](#raw-payload-retention) and the fleet rule in [design-principles.md](https://github.com/hyperi-io/dfe-infra/blob/main/docs/design-principles.md).

## Autoparse

Off by default. With a transport's `autoparse.enabled` on, the receiver runs grippo's format detection over each text record it takes and sends a record a format takes as that format's fields. Routes then match the extracted fields.

| Block | Reads | Default `candidates` | A record a format takes |
|-------|-------|----------------------|-------------------------|
| `syslog.autoparse` | the syslog message, over UDP, TCP and TLS | `[cef, leef, xml]` | the header fields as without autoparse, the message's fields under its format (`cef.*`), and no `message`. A message that is a JSON document goes under `json` as sent |
| `splunk_hec.autoparse` | each `/services/collector/raw` line | `[syslog, cef, leef, xml]` | the request's `host`, `source`, `sourcetype` and `index`, the line's fields under its format, and no `message` |
| `server.autoparse` | each line of an `/ingest` body that does not open JSON | `[syslog, cef, leef, xml]` | one record a line, the line's fields at the top level |

A syslog line on HEC `/raw` or `/ingest` is taken as `syslog`, and its body is detected in turn, so a CEF body lands under `cef`. A record no format takes is sent as it is with autoparse off: an `/ingest` line is then rejected as not JSON. A record whose fields would take more than 32 MiB to parse isn't parsed. A Windows event whose `EventData` repeats `Data` is taken as `xml`, the repeated element written as a list. Each record counts on `receiver_autoparse_hits_total{transport,format}` or `receiver_autoparse_misses_total{transport}`.

`candidates` names grippo formats in the order they are tried. An empty list or a format this build doesn't detect fails the config load. The block is read when the listener starts, so a change takes a restart.

`autowash` reads as `autoparse` in a config file, for Leeloo (The Fifth Element). A block setting both fails to load, and an environment override spells it `AUTOPARSE`.

## Syslog parsing

An RFC 3164 token is the app name when it reads `name:` or `name[pid]:`, with the name drawn from ASCII alphanumerics and `-_./`. Anything else stays at the front of `message`, so a tagless PAN-OS line keeps its whole CSV body and FortiGate keeps its leading `date=`. A Cisco sequence number (`123456:`) is kept in `sequence`, and the zone name a stamp ends with (`EST:`) in `timezone`. A `*` or `.` clock marker is read past.

A `UTC` or `GMT` stamp is read as UTC. Any other zone name is read in `syslog.timezone`, because `EST`, `CST` and `IST` each name more than one offset, so a device stamping its own zone needs `syslog.timezone` set to that zone's current offset. A fixed offset doesn't follow daylight saving. Compare `timezone` with the setting to spot a mismatch.

A name before a colon is a zone when two of three hold: the stamp has fractional seconds, the name is `UTC`, `MSK` or three to five capitals ending in `T`, and a `%` mnemonic follows it. Otherwise it is the host. Fractional seconds are kept on any 3164 stamp, host or no host. A stamp with no zone is read in `syslog.timezone` (default `UTC`), never the receiver's local zone. A PRI with no parseable header after it still gives the facility and severity, and stays out of `message`.

RFC 5424 structured data that does not parse, like `[x@1 k=v]`, stays in `message` as sent, and the elements that did parse still land in `structured_data`. A byte order mark at the start of the message and NUL bytes at its end are dropped.

## Syslog over TCP and UDP

On TCP and TLS a frame is octet-counted (RFC 6587) when it opens with a count, one space and the `<` of a PRI. Anything else is an LF-terminated line, so a line opening with digits, like `2026 Oct 11 ...`, is never read as a count. A message over `syslog.max_message_size` is skipped and counted as dropped (reason `oversize`), and the connection goes on: an octet-counted one by its count, a line up to its LF. A count over `syslog.max_frame_size` (default 256 KiB) is not trusted as a count, and that frame is read as a line.

Syslog UDP reads every datagram ready on a wake, up to `syslog.udp_batch_size` (default 64), in batched receive calls, and hands them to the pipeline as one batch. The queue for the pipeline takes up to `syslog.udp_queue_size` bytes of memory (default 16 MiB) for each UDP listener, on top of the pod's other memory. A read that doesn't fit is counted as dropped, reason `queue_full`, but for one bigger than the whole queue, which an empty queue takes.

Its socket asks for a `syslog.udp_recv_buffer_size` receive buffer (default 8 MiB), and logs a warning when `net.core.rmem_max` grants less. Datagrams the kernel drops for a full buffer are read from `/proc/net/udp` every 10 seconds and counted as dropped, reason `kernel`. Syslog TCP settles every frame one read brought in with a single hold on the pipeline.

## HTTP bodies

`/ingest` takes these bodies, gzipped or not, and splits a batch without rewriting its records, but for a line break between two members, which becomes a space:

- A JSON object is one record.
- A JSON array is one record an element.
- An object whose only key is `events`, holding an array of objects, is one record a member. hyperi-agent sends this by default. With another key beside `events`, or a member that isn't an object, the body is one record.
- NDJSON is one record a line.

A bad record doesn't reject the batch it came in. The others are taken, the bad one goes to the DLQ and the answer is 200. When no record is stored or dead-lettered the answer is 400 and nothing is kept ([what a sender is told](internals.md#what-a-sender-is-told)). A JSON array with one element nested past 64 levels is refused whole.

A batch over 100,000 records is rejected with a 400. An XML body is split as below, and lines of text need [autoparse](#autoparse).

## XML bodies

`/ingest` reads a body as XML when its `Content-Type` is `application/xml`, `text/xml` or any `+xml` type, and by nothing else. XML sent as `application/json` is refused as invalid JSON.

grippo's XML reader makes the records. With `server.xml.record: auto` they are the children of the first element that repeats a child name, else the whole document is one record. A path such as `/feed/entry` names the record element instead. A record holds attributes as `@name`, text as `#text`, children as arrays and `_xml` (element, path, index).

| `server.xml` key | Default | Meaning |
|---|---|---|
| `record` | `auto` | `auto`, or a slash path of local names |
| `arrays` | `always` | `auto` makes only a repeated child an array |
| `namespaces` | `strip` | `strip`, `keep` or `expand` |
| `dialects` | `auto` | `auto` unwraps a SOAP 1.1 or 1.2 envelope to its Body, `off` reads it as plain XML |
| `limits.max_depth` | `64` | Element nesting past this is refused |

The block is grippo's XML reader config, so its other keys (`single`, `carry`, `attr_prefix`, `text_key`, `trim_text`, `meta_key`, `envelopes` and the rest of `limits`) are read too. [config-schema.yaml](config-schema.yaml) lists each with its default.

A SOAP Fault is one record holding `version`, `code` and `reason`. A `<!DOCTYPE>` is refused, so no entity is expanded. A body that is not well-formed, nests past `limits.max_depth`, holds a record over `server.max_body_size` (or a lower `limits.max_record_bytes`) or ends part way in is a 400, counted on `receiver_parse_failures_total{transport="http"}`. So is a body of more than 100,000 records.

The pipeline refuses JSON nested past 64 levels, and `arrays: always` makes each element an object inside an array, so a document nested about 30 elements deep or more is refused there whatever `limits.max_depth` says.

`syslog.message_xml: true` (default `false`) adds a message that begins with `<` as one JSON document in `message_xml`, beside `message`. It is never split and a SOAP envelope is left whole. A message the reader refuses is counted on `receiver_parse_failures_total{transport="syslog"}` and lands without the field.

## OTLP exports

The HTTP port takes `/v1/logs`, `/v1/traces` and `/v1/metrics` as protobuf or OTLP/JSON. JSON needs a `Content-Type` of `application/json`. An export with no `Content-Type`, or one that isn't JSON, is read as protobuf. The answer is in the export's own format. The gRPC port takes the three `Export` methods. Both take a body as it is or compressed with gzip or zstd, and answer any other encoding with a 415 or `UNIMPLEMENTED`.

In `hyperdx` mode an OTLP log record is one row of the `otel_logs` table, with the columns the OpenTelemetry Collector's ClickHouse exporter writes. scalo's `iter_log_rows` makes it, and the receiver names an empty `SeverityText` from `SeverityNumber` (`TRACE` to `FATAL`). A record with no event time takes its observed time as `Timestamp`, and `ObservedTimestamp` isn't sent because the table has no such column. In `generic` mode the record is a JSON envelope with both times, the body as native JSON and bytes as hex.

## Vector and OTLP metric records

The gRPC listener speaks Vector's sink protocol and scalo's own. A record over scalo's is the JSON its sender wrote, handled as a line of an NDJSON body is, and its key and headers aren't read. A Vector metric becomes a record with `_vector_type: "metric"`, its name, namespace, kind, tags (`tags_v2` where sent, a multi-valued tag as an array) and `interval_ms`, and its value under its kind: `counter`, `gauge`, `set`, `distribution`, `aggregated_histogram`, `aggregated_summary` or `sketch`. One with no value is refused with `INVALID_ARGUMENT`.

Each OTLP data point is one record. An exponential histogram has its buckets either side of zero as `positive_offset` and `positive_bucket_counts` and the `negative_` pair (`PositiveOffset`, `PositiveBucketCounts` and so on in `hyperdx` mode), with `zero_threshold` in `generic`. A data point's exemplars ride on its record: `exemplars` in `generic`, the `Exemplars.*` arrays in `hyperdx`, trace and span ids as hex. Remote write builds its records the same way, and both modes hold every OTLP exemplar and bucket.

A record also has its start time, flags, description and unit, and a sum or histogram its aggregation temporality (1 delta, 2 cumulative), a sum its monotonicity too. In `hyperdx` mode the keys are the columns of the `otel_metrics_*` tables, with the service name, scope and schema URLs. An empty text, a zero start time and zero flags are left out, so the column default applies.

## Prometheus Remote Write records

`prometheus_rw.mode: native` (default) writes each sample, each exemplar (`_type: "exemplar"`) and each native histogram (`_type: "histogram"`) as a separate record, with the series labels as top-level fields. A histogram record has `count`, `sum`, `schema`, `zero_threshold`, `zero_count`, `reset_hint`, its buckets as `positive_offset` and `positive_bucket_counts` (and the `negative_` pair), the Prometheus index of the first bucket and every count from there with gaps filled, and `custom_values` for a custom-bucket histogram.

`otel` and `hyperdx` write the OTLP converter's metric types: an exponential schema as `exponential_histogram` (the OTel offset is the Prometheus index less one), a custom-bucket histogram as `histogram` with its bounds as `explicit_bounds`. A series' exemplars ride on its last record: `exemplars` in `otel`, the `Exemplars.*` arrays in `hyperdx`, with the `trace_id` and `span_id` labels lifted out.

What those types cannot hold is counted on `receiver_prometheus_rw_unrecorded_total{kind}`, never dropped silently: `exemplar` for exemplars sent with no sample of their series (Prometheus sends them in a separate series), `float_histogram`, as OTel keeps histogram counts as integers, and `unknown_schema`. `mode: native` records all three. A histogram with spans naming more than 4096 buckets, a negative gap, or more buckets than it has counts is refused as malformed with a 400.

## Raw payload retention

`_raw`, a dfe-schemas common-header field, holds raw data the source provided: a syslog line, a HEC `/raw` line, a flow record. The parsed event is unchanged. A JSON payload lives in `_json` alone, so the JSON transports never write `_raw`. dfe-loader never overwrites a `_raw` the record has. Without one, `_raw` takes the first field the loader's `metadata.raw_source_fields` lists (default none) when `metadata.capture_raw` is on (the default), or what an `@renamed` or `@source` on the `_raw` column names.

The reason to populate it here is fidelity the loader cannot recover. For syslog the loader sees `message`, the body after the PRI and header, and the exact wire spacing is gone. A line with a header the parser does not recognise becomes `message = <whole line>`, which reads the same as a clean parse. `_raw` alone separates them.

Capture is off by default for two reasons. It roughly doubles produced bytes for text protocols, on top of a full-text index downstream. And `_raw` is the payload *before* parsing, so redaction, masking or field-dropping applied downstream to the parsed fields does not reach it. Enable capture for a source when retaining its raw payload at that sensitivity is acceptable, and redact `_raw` wherever the parsed fields are redacted.

```yaml
raw_capture:              # common default for syslog, HEC /raw and flow
  enabled: false
  max_bytes: 65536        # 0 = unlimited
  on_oversize: truncate   # truncate | omit
syslog:
  raw_capture:
    enabled: true         # per-transport override, inherits the rest
```

Every field is optional at both levels: an unset field inherits, so "off" and "not configured" stay distinguishable. Flat env vars work at both levels (`DFE_RECEIVER_RAW_CAPTURE_ENABLED`, `DFE_RECEIVER_SYSLOG_RAW_CAPTURE_ENABLED`). `_raw_truncated: true` marks a value cut to `max_bytes`, and `_raw_lossy: true` a HEC or flow value with its invalid UTF-8 replaced by U+FFFD.

| Transport | What `_raw` holds |
|-----------|-------------------|
| `syslog` | the received line, PRI and header included, its invalid UTF-8 replaced before capture and counted on `receiver_lossy_decodes_total`, so it never has `_raw_lossy` |
| `splunk_hec` | `/raw`: the original line bytes |
| `flow` | the decoder's verbatim records -- a JSON array in `canonical`, the single record in `exploded` |

The other listeners do not offer the knob: their payload is JSON or passes through untouched, which the loader keeps whole in `_json`. `_raw` exists in the `timeseries` common-header profile and no other. A source using `minimal` or `passthrough` pays for capture at the receiver and has the field dropped at the loader, and the receiver cannot see the destination profile to warn.

## One-way UDP

Off by default. Each payload a scalo `transport-udp` sender packs is one JSON record. See [one-way-udp.md](one-way-udp.md).

## Kafka

Off by default. Each record of the topics named is one JSON record. See [kafka-in.md](kafka-in.md).

## Flow (NetFlow + sFlow)

Off by default: set `flow.enabled` to turn it on. Native UDP ingestion for NetFlow v5/v9, IPFIX and sFlow v5, with autosense dispatch on each of the default ports (2055, 4739, 6343). `canonical` output (default) is one JSON envelope per UDP datagram with a `flows: [...]` array, and `exploded` one envelope per flow record, which multiplies the events. A record's kind is `flow`, `counter` (an sFlow counter sample), `security_event` (an NSEL firewall event, Cisco ASA firewallEvent / NF_F_FW_EVENT) or `nat_translation` (a CGNAT NAT44 natEvent). One listener per port takes every flow protocol by default, and `flow.split:` runs a NetFlow listener and an sFlow listener instead.

Each observation domain of each v9 and IPFIX exporter keeps a separate template set, since a template id is unique within its domain alone. It holds at most `flow.netflow.template_cache.max_per_exporter` (default 1000) of them, v9 and IPFIX together. A template past the cap evicts that exporter's oldest, counted on `flow_template_evicted_total`, and the exporter sees template misses until it resends the template. At most `max_exporters` exporter and domain pairs are kept. A new pair past that evicts the least recently heard 1% (at least one), counted on `flow_template_evicted_total`, so a flood of spoofed sources pushes out idle exporters before live ones.

A flow record no rules row routes goes to its listener's topic: `flow.netflow.topic` and `flow.sflow.topic`, or the `topic` of each `flow.split` side. A topic left empty is the listener's source plus `routing.topic_suffix`, so `netflow_land` and `sflow_land` by default. A row that assigns the record a `_source` routes it as any other record. Every `flow:` key is in [config-schema.yaml](config-schema.yaml).

Limits:

- NetFlow v7, a Cisco variant for early-2000s Catalyst switches, is refused as a parse error, counted on `transport_decode_err_total{transport="netflow", reason="parse_err"}`.
- Template misses count as parse errors, on `transport_decode_err_total{reason="parse_err"}`.
- NetFlow v5 `First` and `Last` and v9 `flowStartSysUpTime` and `flowEndSysUpTime` are uptime readings. They resolve to RFC 3339 in UTC against the export header's uptime and unix time, and `duration_ms` is their difference. An IPFIX header carries no uptime, so IPFIX sysUpTime fields give `duration_ms` and leave `t_flow_start` and `t_flow_end` unset.
- The Linux listener drains up to 256 datagrams per readiness wake with `try_recv_from`, one syscall each, with no `recvmmsg` batching.
