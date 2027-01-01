# Relay from a remote site

A remote site sends its records to a central receiver in blocks, over OTLP or `POST /ingest`, and deletes a block once central says it's stored. This page is for the operator who joins the two.

## Give the site a credential

A relay credential is a bearer token whose id names the site. This config is for production (`APP_ENV=production`), which refuses a plaintext Kafka broker:

```yaml
server:
  bind_address: "0.0.0.0:8443"
  tls:
    enabled: true
    cert_file: /etc/dfe-receiver/tls.crt   # with its whole chain
    key_file: /etc/dfe-receiver/tls.key
  auth:
    mode: bearer
    bearer:
      secret_source: "file:/etc/dfe-receiver/tokens"   # one <site>:<token> a line
otlp:                                           # what a site's receiver sends to
  enabled: true
  tls:
    enabled: true
    cert_file: /etc/dfe-receiver/tls.crt
    key_file: /etc/dfe-receiver/tls.key
  auth:
    mode: bearer
    bearer:
      secret_source: "file:/etc/dfe-receiver/tokens"
kafka:
  brokers: ["kafka:9093"]
  tls:
    enabled: true
routing:
  dlq:
    file_durable: true
    file_path: /var/spool/dfe/dlq
ingest_bindings:
  credentials:
    site-a:
      relay:
        writes:
          - { org: acme, sources: [web, dns] }
```

**Use TLS off a trusted network.** A relay credential works without it, but then the token and every record cross in clear text.

- `writes` lists each org the site may write to, and the sources it may write there.
- `forwards` lists the sites whose records this one passes on ([below](#send-sites-through-a-middle)). Each needs a relay credential here, with its own `writes`.
- A credential has `relay` or `orgs`, never both, and takes no `default_org`.

The token works on `POST /ingest` and on both OTLP ports. Every other listener treats it as unknown.

Send one record, with `/etc/dfe-receiver/tokens` holding `site-a:<token>`:

```bash
echo '{"_org_id":"acme","_source":"web","message":"hello"}' |
  curl -i --data-binary @- -H 'Authorization: Bearer <token>' \
    -H 'dfe-relay: 1' https://central:8443/ingest
```

A stored block is a 200 that carries the count:

```text
HTTP/1.1 200 OK
dfe-relay-stored: 1
```

The record lands on `web_land`, the topic of its `_source`. No rule runs on it. Central adds `_timestamp_relayed`, when the record reached it, and keeps a `_timestamp_received` in epoch milliseconds.

## Set up the site

The site runs a receiver with a `relay` section, and no `kafka` or `destinations`:

```yaml
server:
  bind_address: "0.0.0.0:8080"
routing:
  default_org_id: acme    # for a record that names no org
  default_source: web     # for a record that names no source
relay:
  path: /var/spool/dfe-receiver/relay
  max_disk_bytes: 53687091200   # 50 GiB
  otlp:
    endpoint: https://central.example.com:4317   # port 4318 with protocol http
    protocol: grpc
    token_file: /run/secrets/relay-token         # holds site-a:<token>
```

A one-tenant site sets both routing defaults to a pair in its `writes`, as central takes no other. Unset, they're `default` and `main`.

Records wait under `relay.path` until central has stored them. At `max_disk_bytes`, 8,388,608 or more, the site turns new records away and keeps the old. 0, the default, is all the disk has free.

The `owner` file in `relay.path` holds the way out and the name the queue is sent under, from `token_file` or `relay.files.site`. Changing either needs an empty queue, or the start fails.

**Mount a volume that outlives the pod at `relay.path`.** In a container, the container's own disk stops the start. A tmpfs or an `emptyDir` passes, and loses its records with the pod. On a plain host, the system disk logs a warning.

- `endpoint` is `https://`, or `http://` with `allow_insecure_transport: true` and no `tls`. `tls.server_name` needs `protocol: grpc`.
- `transport: grpc` and an empty `routing.default_source` are rejected too.
- `routing.enrich` and `server.acknowledgements.enabled` stay at `true`, the default.
- `routing.dlq` and `buffer` do nothing on a site.
- Windows event bookmarks go in the `windows` folder under `relay.path`. A `wec.bookmarks.file.path` of your own stays under `relay.path`, with no `..`.
- A change to `relay` needs a restart. A reload with one is rejected whole.

### Send NDJSON to central's HTTP port

A site that can't reach an OTLP port at central, because a proxy passes web traffic alone, can post its blocks to `/ingest` instead:

```yaml
relay:
  path: /var/spool/dfe-receiver/relay
  max_disk_bytes: 53687091200
  http:                         # in place of otlp
    endpoint: https://central.example.com:8443   # /ingest is added
    token_file: /run/secrets/relay-token
```

- A path on `endpoint`, such as a gateway's, stays in front of `/ingest`.
- `allow_insecure_transport` and `tls` work as under `otlp`, without `tls.server_name`.
- Central gets no metrics about the site, so no `receiver_relay_site_` gauge.
- A receiver that other sites send to can't use it, as NDJSON doesn't say which site a record is from.

### Send sites through a middle

Where sites can't reach central themselves, a receiver between them can take their blocks and send them on, with its own records. It has a `relay` section, as a site does, and a credential for each site, as central does.

Central lists each site too, and names it in the middle's `forwards`:

```yaml
ingest_bindings:
  credentials:
    site-a:
      relay:
        writes:
          - { org: acme, sources: [web, dns] }
    middle:
      relay:
        forwards: [site-a]   # add writes for the middle's own records
```

- Central needs no token for a site behind the middle.
- Each record is held to its own site's `writes` at both, and counted under that site.
- **Whoever holds the middle's token can write as any site in its `forwards`.**
- For a middle behind another middle, central's `forwards` lists it as well as its sites.
- The middle needs the `server.auth` and `otlp` settings central has, and none of its `kafka` or `routing.dlq` ones.

A middle can't deliver records or keep dead letters. It wraps a bad record as the site's own dead letter and sends it on.

A record that more than 8 receivers have passed on is dead-lettered as `loop`. Two middles that send only to each other drop it after its second trip, counted as `loop_ended` and logged as an error.

## Write signed files

A site with no network path to central can write its records to signed files. Something outside DFE, such as a copy job or removable media, carries them to central, where dfe-fetcher reads them under its `signed_files` section.

```yaml
relay:
  path: /var/spool/dfe-receiver/relay
  files:                        # in place of otlp or http
    path: /var/spool/dfe-receiver/files
    signing_key_file: /run/secrets/site.key
    site: north-1               # a-z, 0-9 and -
```

Make the site's key pair with OpenSSL 3.5 or later:

```bash
openssl genpkey -algorithm ML-DSA-87 -out site.key
openssl pkey -in site.key -pubout -out north-1.pub
```

`site.key` is private and stays at the site. dfe-fetcher gets `north-1.pub`, under the same site name.

- **Mount two volumes**, one at each `path`, that user 1000 can write to. On separate disks, the queue still takes records when the files' disk is full or fails. The start logs a warning where both are on one disk.
- A file goes out at 64 MiB of records, or once its oldest has waited a minute. What a stopped site still holds goes out at its next start.
- Copy everything in `outbox/` under `files.path`, in any order, and remove nothing. Each numbered file is a `.ndjson.zst` with its `.manifest`, and a `.list` each hour names what was sent.
- The files are signed, not encrypted. Anyone who can read them can read the records.
- A file stays for 72 hours, so size the disk for three days of files and about 257 MiB more, which the site keeps free for the next one.
- `max_disk_bytes` is 134,217,728 or more here, or 0.
- A receiver that other sites send to can't write files, as a file names only the site that wrote it.

## What the site sends

- NDJSON, one JSON object a line with no empty lines, and a line feed after the last one too.
- `dfe-relay`, once, with the number of records.
- A record with line breaks in it, such as pretty-printed JSON, goes in a block by itself with a count of 1.
- `_org_id` and `_source` in every record, as strings.
- At most 100,000 records a block, 900 KiB (921,600 bytes) a record and `server.max_body_size` a block, before and after gzip.
- `Content-Encoding: gzip`, or none.

Over OTLP a site also sends metrics about itself every 15 seconds, beside the queue, so a backlog doesn't delay them. Central serves the five gauges named `receiver_relay_site_` in [metrics.md](metrics.md) under the site's credential, whatever the request says, and drops any other name. None of them go to Kafka. With a `dfe-relay` count of data points, the answer repeats it in `dfe-relay-stored`.

Over OTLP a block is one logs export. Each log record's body is one record, as a string or bytes, and `dfe-relay` is a header, or metadata on gRPC. A block there can be gzip or zstd, and on gRPC its size limit is `otlp.max_message_size`.

## What the site is told

Only a 200 with one `dfe-relay-stored`, equal to the number of records sent, lets the site delete a block. After any other answer, or none, it keeps the block.

| Answer | Why | What to do |
|---|---|---|
| 200 with `dfe-relay-stored` equal to the number sent | Every record is delivered or dead-lettered | Delete the block |
| 200 with no `dfe-relay-stored`, two, or another number | Something between the two dropped or changed the header | Let the header through unchanged, then send the block again |
| 400 | No count, one that isn't a whole number above zero, bad gzip, no last line feed, or a token that isn't a relay's | Fix what the body names, as the same request gets the same answer |
| 401 | Central doesn't know the token | Fix the token |
| 408 | The block took longer than `server.request_timeout_ms` | Send it again |
| 413 | The block is over `server.max_body_size`, sent or opened, or too big for `server.max_request_memory`, or over 100,000 records, or holds a record over 900 KiB. Or its records aren't as many as `dfe-relay` says, or two or more have an empty line among them | Halve the block and send each half. Move a record that gets a 413 by itself out of the queue, and keep it |
| 415 | The encoding isn't gzip | Send gzip, or none |
| 429 | The site is over `server.rate_limit` | Wait, then send it again |
| 503 | Central couldn't store every record, or is overloaded | Wait the seconds in `Retry-After`, then send it again |

Over OTLP HTTP the answers are the same, but a count that doesn't match the records gets a 400. gRPC answers `OK` with `dfe-relay-stored` as metadata, `INVALID_ARGUMENT` for a 400, `RESOURCE_EXHAUSTED` for a 413 and `UNAVAILABLE` for a 503. A site's receiver halves a block that is too large.

**A record can arrive twice.** A block that isn't confirmed may have been stored in part, and sending it again stores those records again.

A 503 that keeps coming back is often a topic the cluster doesn't have. Central's log names the topic and the site.

## Bad records

A record central can't take is dead-lettered with the reason `site <id>: <reason>`, and the rest of its block is stored. The block is still confirmed, and the count includes the dead letter.

By default a dead letter goes to the Kafka topic `routing.dlq.topic`, and to a file under `routing.dlq.file_path` when Kafka can't take it. The files don't last for ever: `routing.dlq.file_max_files` and a 30-day limit delete old ones.

**A dead letter carries no `_org_id`, on purpose.** Central couldn't hold the record to the site's list, so its org is only a claim. A record that passed the check keeps its org when a destination then turns it down. One that isn't valid JSON, or holds `_org_id` twice, is kept as sent under `_raw`. One nested over 64 levels deep loses its last `}` there.

### A site's own dead letters

A site has no dead-letter file. It wraps a record it can't send as it is, and sends that like any other:

```json
{"_dead_letter": "<reason>", "_raw": "<the record's text>", "_org_id": "acme", "_source": "web"}
```

- `_org_id` and `_source` are there where the site knows them. Central checks the ones it gets against `writes` and keeps them on the entry. One off the list counts as `not_allowed`, like any bad record.
- `_raw_lossy: true` marks text that wasn't UTF-8, and `_raw_truncated: true` text cut to fit 900 KiB.

Central puts it in its own dead letters with the reason `site <id>: <reason>`, the site's part cut to 200 characters. It counts as one record of its block, and a block is refused while its dead letters can't be written.

## What central needs

A site deletes what central confirms, so central refuses a relay credential on settings that could lose a confirmed record. The error names the first key to change.

| Setting | Value |
|---|---|
| `server.acknowledgements.enabled` | `true`, the default |
| `otlp.acknowledgements.enabled` | `true`, the default, where sites send over OTLP |
| `server.max_request_memory` | 0, the default, or 16,777,216 or more |
| `routing.dlq.enabled`, `routing.dlq.file_enabled` | `true`, the default |
| `routing.dlq.file_durable` | `true`. Unset, it's on only with `wec.enabled` |
| `routing.dlq.file_path` | A folder central can write to. A dead-letter file there is one it can read and write |
| `routing.dlq.mode` | Anything but `kafka_only` |
| `routing.dlq.file_max_bytes` | 1,234,264 or more. The default is 32 MiB |
| `kafka.librdkafka_overrides` | `acks` and `request.required.acks`, with or without `topic.`, at `all` or unset. `delivery.report.only.error` at `false` or unset |
| `destinations.<name>.grpc.confirms_delivery` | `true`, the default |

`routing.dlq.file_max_bytes: 0`, no limit, works only where no dead letter goes to Kafka.

A token names the site, so `server.auth.mode` is `bearer`, or `both` with `bearer` tokens, and `otlp.auth.mode` is `bearer`. For each site that signs in here, one of those ports reads its token, from a `secret_source` or from a `bearer.tokens` entry of its own.

At the start, a wrong setting stops the receiver. On a reload, central keeps the config it has.

## Reload or restart

With `--config`, central reloads when the file changes or on SIGHUP. A new site, a changed `writes`, the token file and gRPC destinations all apply with no restart.

`server.acknowledgements`, `kafka` and `routing.dlq` need a restart, and so do the body size, timeout and rate limits under `server`. So do `otlp.enabled`, `otlp.acknowledgements` and turning `otlp.auth` on or off. If central started without the settings above, a reload that adds a site fails, even when the new file has them.

To take a site out, remove it from `ingest_bindings` and from the token file. Its blocks then get a 400, and a 401 once the token is gone. After that reload its gauges read NaN, as they do for a site moved behind a middle, so neither alert below fires for it.

## What to watch

Central's metrics listener serves these:

| Metric | Labels | Watch for |
|---|---|---|
| `receiver_relay_last_contact_timestamp_seconds` | `site` | A time that stops moving, or 0: nothing gets through from the site |
| `receiver_relay_last_stored_timestamp_seconds` | `site` | A time that stops moving: no block of the site's is stored |
| `receiver_relay_site_oldest_record_seconds` | `site` | A rise: the site's queue isn't draining |
| `receiver_relay_site_last_stored_timestamp_seconds` | `site` | A time behind central's own: the site isn't getting its answers |
| `receiver_relay_site_queue_bytes` | `site` | A steady rise: records come in faster than they go out |
| `receiver_relay_site_disk_free_bytes` | `site` | A fall towards 0, where the site turns new records away |
| `receiver_relay_site_set_aside_records` | `site` | Any rise: the site holds records central will not get by itself |
| `receiver_relay_blocks_refused_total` | `site`, `reason` | `not_stored` and `no_topic`, central's to fix |
| `receiver_relay_records_dead_lettered_total` | `site`, `reason` | Any rise. `not_allowed` is a pair not in `writes` |
| `receiver_relay_site_dead_letters_total` | `site` | Any rise: the site has records it can't send as they are |
| `receiver_relay_records_stored_total` | `site` | Records delivered, dead letters not included |
| `pipeline_delivery_guarantee` | `guarantee`, `reason`, `listener` | `http`, or `otlp` for sites on OTLP, at anything but `at_least_once` |

The site's own metrics listener serves these:

| Metric | Labels | Watch for |
|---|---|---|
| `spool_segments_lost_total` | `store` | Any rise: a file of its queue has gone from the disk, and its records with it |
| `store_forward_set_aside_total` | `reason` | Any rise: records set aside as `refused`, `damaged` or `undecodable` |
| `spool_quarantined_total` | `trigger` | Any rise: damaged data set aside, such as the end of the queue at a start |

A power cut in the middle of a write can add one to `store_forward_set_aside_total` for a record the site never answered for. Its sender sends that one again.

What's set aside is in a `corrupt-*` folder under `relay.path/queue` and isn't sent. The site's log names the folder.

Two alerts cover a site nobody visits, here at 15 minutes:

```promql
# No contact
time() - max by (site) (receiver_relay_last_contact_timestamp_seconds) > 900

# Contact, and nothing stored
time() - max by (site) (receiver_relay_last_contact_timestamp_seconds) < 900
  unless time() - max by (site) (receiver_relay_last_stored_timestamp_seconds) < 900
```

- **No contact:** the site is down, cut off, using a wrong token, or never appeared. A site behind another never signs in at central, so watch it on the metrics of the receiver it sends to.
- **Contact, and nothing stored:** central refuses the site's blocks, or the site has no records to send.

Give both a `for: 15m`, because a restart of central clears the times.

A request turned away before its block is read has no `site`. Those are in [metrics.md](metrics.md): `receiver_auth_failures_total`, `receiver_rate_limited_total`, `receiver_body_size_rejected_total` and `receiver_request_timeouts_total`.
