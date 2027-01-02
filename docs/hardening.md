# Internet-Facing Hardening & Fronting Architecture

**dfe-receiver is the internet-facing ingest component in the DFE stack. dfe-ui, dfe-hyperdx and, where it is deployed, culvert take untrusted input as well (`dfe-infra/docs/threat-model.md`).**

Application-level hardening, and cost-conscious fronting on Kubernetes and AWS.

---

## What the Receiver Enforces

| Protection | Status | Config |
|---|---|---|
| Request body size limit (413) | 10 MiB (HTTP, OTLP HTTP, HEC, RW), 1 MiB (webhook). The body extractors read to the same limit | `server.max_body_size` (HTTP, OTLP HTTP), `splunk_hec.max_body_size`, `prometheus_rw.max_body_size`, `webhook.max_body_size` |
| Request timeout (408) | 30s, every HTTP listener, a held answer ending inside it. Both gRPC listeners add the acknowledgement hold, which starts once the body is decoded, and answer `CANCELLED` past the sum | `server.request_timeout_ms` (HTTP, OTLP HTTP, gRPC, OTLP gRPC), `splunk_hec.request_timeout_ms`, `prometheus_rw.request_timeout_ms`, `webhook.request_timeout_ms` |
| Slowloris protection | 5s for a request's headers from their first byte, HTTP/1 on every HTTP listener | `HEADER_TIMEOUT`, `src/server/http/header_clock.rs` |
| Request header limit (431) | 64 KiB on HTTP/1, 16 KiB on HTTP/2, every HTTP listener (hyper) | `HTTP1_BUFFER`, and hyper's default on HTTP/2 |
| Connections closed for a limit | Counted by transport and reason (`over_limit`, `no_first_byte`, `frame_timeout`, `write_timeout`, `idle`, and on Windows event collection `not_signed_in` and `host_connections`) | `receiver_connections_closed_total` |
| First byte timeout | 30s, every TCP listener the receiver accepts on: a connection that sends nothing by then is closed | `server.connections.first_byte_timeout_ms` |
| Frame timeout | 30s, every raw TCP listener (syslog TCP and TLS, Lumberjack, Fluent Forward, GELF): once a frame's first byte arrives, a frame not whole by then closes its connection and frees its place under the cap. An oversize syslog or GELF frame being skipped is still a frame in progress. Time between whole frames and time a frame waits on the pipeline are not counted. A 32 MiB Lumberjack or Fluent frame needs about 1 MiB/s to arrive in time | `server.connections.frame_timeout_ms` |
| Connection idle timeout | 300s with no request in flight, every HTTP listener, HTTP/1 keep-alive and HTTP/2 alike. A peer that doesn't finish the graceful close is dropped. Lumberjack, Fluent Forward and GELF are in the raw TCP row below. The gRPC and OTLP gRPC listeners aren't covered, so limit who can reach those two ports with `server.ip_filter` or the network | `server.connections.idle_timeout_ms` |
| Syslog TCP idle timeout and keepalive | Syslog TCP and TLS close a connection with no frame for 600s, a frame part way in being the frame timeout's. Keepalive probes start after 60s quiet and repeat every 60s, so a peer that has gone frees its place | `syslog.idle_timeout_ms` (0 = keep), `syslog.tcp_keepalive_secs` (0 = off) |
| Lumberjack, Fluent Forward and GELF idle timeout and keepalive | An idle connection is kept by default, under the cap, since closing one under a sender can lose its next line. Keepalive probes start after 60s quiet and repeat every 60s, so a peer that has gone frees its place. The bytes a connection buffers, on these and syslog TCP, are held against the memory guard, and a connection whose bytes don't fit is closed. A buffer grown for a large message is given back once the message is done | `lumberjack.idle_timeout_ms`, `fluent.idle_timeout_ms`, `gelf.idle_timeout_ms` (0 = keep), and `tcp_keepalive_secs` beside each (0 = off) |
| HTTP/2 keep-alive | Ping every 60s, close after 20s unanswered, every HTTP listener and both gRPC listeners | `server.connections.http2_keep_alive_interval_ms` |
| HTTP/2 stream cap | 200 open streams per connection, every HTTP listener and both gRPC listeners. The client is told the cap, and a stream past it is refused | `server.connections.http2_max_concurrent_streams` |
| Connection cap | 10,000 open connections per listener, every TCP listener and both gRPC listeners. One past it is closed as it is accepted. The cap doesn't follow the memory limit, and each connection takes memory ([resources.md](resources.md#what-a-connection-takes)) | `server.connections.max_per_listener` (0 = no cap) |
| Windows event collection caps | One connection for each 512 KiB of the memory guard's limit. Half of them at most have no signed-in host yet, and one host holds 8. A body is 512,000 bytes at most (413). One batch of a subscription waits at a time, and the next gets the retry fault | `wec.max_connections` |
| Concurrency limit | 10,000 in-flight requests default, per HTTP listener. A request past it is answered 503 with `Retry-After` at once, never queued | `server.max_concurrent_requests` |
| Per-IP rate limiting | GCRA via tower-governor, opt-in, per HTTP listener, keyed on the TCP peer (forwarding headers from `server.trusted_proxies` alone). Clients with a refilled budget are dropped from its key map every 5s | `server.rate_limit.*`, `server.trusted_proxies` |
| Flow per-source rate limiting | Token bucket per UDP source, opt-in. The bucket map never holds more than `cache_size` (default 4096) sources: a further source past it evicts an idle bucket where one is among the first 32 looked at, else the first, counted on `flow_rate_limit_evicted_total`, so spoofed sources cannot grow it | `flow.rate_limit.*` |
| IP filter (allowlist/denylist) | CIDR trie, connection-level reject, in every accept loop the receiver runs, the gRPC and OTLP gRPC ports included. An unknown mode, a bad CIDR or an empty allowlist stops startup | `server.ip_filter.*` |
| 503 backpressure | While the pipeline is not ready, HTTP ingest, HEC, remote write and OTLP HTTP answer an authenticated POST with 503 before reading its body, so an unauthenticated caller never learns readiness. The webhook checks the caller and its header secret before it reads the body. A signature covers the body, so a signed request is answered 503 only after it checks out. gRPC answers `UNAVAILABLE` after auth and before it reads the message. Syslog TCP and GELF TCP have no acknowledgement, so they hold off reading the next frame until the pipeline is ready. Lumberjack and Fluent Forward with chunk acks read the frame, acknowledge only what was taken and close, so the sender resends the rest | `Retry-After: 5` |
| TLS termination | Per-protocol. Every TLS listener re-reads its certificate, key and client CA every `refresh_interval_secs`, from a file or a secret reference, and serves a rotated certificate from the next handshake. Every other `tls.*` setting loads once at start, so a change to it is a restart. Every listener defaults to profile `cnsa2`, TLS 1.3 only, and `cnsa2-strict` is the other choice. A listener takes TLS 1.2 senders only through its `tls.exception` with `versions: tls12`, which adds TLS 1.2 with the ECDHE AES-256-GCM-SHA384 suites, is logged at start and can't be set on `cnsa2-strict`. A client certificate must sign with ECDSA P-384 or ML-DSA-87, so an mTLS listener whose clients hold RSA or P-256 keys takes `signatures: public_pki` the same way. scalo logs a TLS 1.2 handshake at most once an hour per profile, with no sender address, and counts each on `tls_tls12_handshakes_total`. The sinks the receiver dials run `cnsa2` too, widened only by an exception on their client `tls` section | `*.tls.enabled`, `*.tls.profile`, `*.tls.exception`, `*.tls.cert_file`, `*.tls.cert_secret` |
| TLS handshake timeout | 10s from the connection's first byte, every TLS listener the receiver accepts on | `server.connections.tls_handshake_timeout_ms` |
| mTLS client auth | Per-protocol | `*.tls.client_auth: required` |
| Bearer token auth | Per-protocol, hot-reloadable | `*.auth.mode: bearer` |
| Header auth | HTTP ingest, HEC and remote write, against `accepted_headers` (or the legacy `header_name`). An unknown `*.auth.mode`, or an accepted header listed with no values, stops startup | `server.auth.mode: header` |
| Credential-less listeners | Refuse to start without client certificates required or the opt-out | `*.accept_unauthenticated` |
| JSON validation | Global, always on: a body that is not JSON is refused with a 400 | Not configurable |
| XML bodies | Read only when the `Content-Type` is an XML type, never sniffed. A `<!DOCTYPE>` is refused outright so no entity expands, and element depth, attributes per element, the bytes of one record (`server.max_body_size`) and 100,000 records per request are capped. The reader is fed 16 KiB at a time, so a body of empty elements stops at the record cap. A refusal is a 400, counted on `receiver_parse_failures_total` | `server.xml.limits` |
| Required field check | Global | `validation.required_fields` |
| Dead-letter queue | Global. The file backend deletes its oldest file first ([the disk it takes](delivery.md#the-dead-letter-queue)) | `routing.dlq`, `routing.dlq.file_max_bytes`, `routing.dlq.file_max_files` |
| Memory pressure backpressure | 503 / `UNAVAILABLE` on HTTP and gRPC ingest | `DFE_RECEIVER_MEMORY_PRESSURE_THRESHOLD`, `self_regulation.*` (`buffer.*` bounds the destination queues and nothing else) |
| Middleware ordering | RateLimit -> Concurrency -> Memory -> Timeout -> BodyLimit -> Auth -> Handler, behind the accept loop's IP filter | Cheapest refusal first |
| Frame size validation | GELF 1MB, Syslog 64KB, Fluent 32MB. An oversize syslog or GELF message is skipped to its delimiter and counted (`receiver_records_dropped_total`, reason `oversize`), and its connection goes on. Fluent Forward has no delimiter to resume at, so an oversize frame closes its connection | Per-protocol limits, `syslog.max_message_size`, `gelf.max_message_size` |
| Request memory cap | A request past the cap gets a 400, or `INVALID_ARGUMENT` or `OUT_OF_RANGE` on gRPC, and a block from a relay site a 413. One there is no room for yet gets a 503 or `UNAVAILABLE` ([Request memory](#request-memory)) | `server.max_request_memory`: 0, the default, is three quarters of the memory guard's limit, which is also the most it can be |
| Decoded-size limits | At most 100,000 records a request, 1,000,000 over scalo's gRPC protocol, with limits on values, nesting and copied text ([Decoded-size limits](#decoded-size-limits)) | Hard-coded |
| Zip-bomb rejection | Lumberjack nested compression rejected. A compressed frame is decompressed one inner frame at a time and refused past 64 MiB | Hard-coded |
| Unsettled events per connection | Lumberjack settles and ACKs a window in parts past 16 MiB of events. A window whose client stops short of its count is settled and ACKed as far as it got, once its first event has waited the frame timeout, and the connection goes on | 16 MiB is hard-coded, `server.connections.frame_timeout_ms` |
| Health/readiness (K8s) | `/readyz`: 503 until every enabled listener but `wec`'s serves, once one stops (drain included), under memory pressure, and on the metrics port while every destination's buffer or spool is full. A spool disk past its usage limit counts as full only while records wait in the spool. `/livez` always answers 200 | Metrics port and the HTTP ingest port |
| Graceful shutdown | CancellationToken + in-flight drain | All handlers |
| Log spam prevention | Sampled (1/100) + debounced (5s) logging. A raw TCP connection that fails logs 1 in 100 of each kind of failure, with how many there have been, and a message with no room in memory logs once per 1s per listener. A rejected credential logs once per 5s per reason, an IP-filter refusal once per 5s per listener, and a counter has every one | Per-protocol |
| `#![forbid(unsafe_code)]` | Entire crate | Cargo.toml lints |

## Request memory

An HTTP or gRPC request over 64 KiB, or one whose body arrives in parts, reserves its body from the memory guard as it arrives and unpacks. A gzipped gRPC message is unpacked the same way, so it reserves what it holds and not what its sender says. A smaller one is charged with its records. Before a request is parsed the reservation goes up to an estimate from its wire form: what it parses into and the text of every record, with each field copied into many records counted for every one. A Fluent Forward or GELF message reserves its estimate the same way.

- A request past `server.max_request_memory` is rejected, a 400 on HTTP and `INVALID_ARGUMENT` on gRPC, with the setting named. A batch over scalo's protocol that can't be decoded within it gets `OUT_OF_RANGE`. An OTLP export gets a 413 or `RESOURCE_EXHAUSTED`, and a relay site's block on `/ingest` a 413.
- One within it holds its reservation until its answer. It gets 503 or `UNAVAILABLE` to retry while the requests under way and the memory in use leave no room.
- With nothing else under way a request may pass the guard's limit, up to 32 MiB under the pod's, or up to `DFE_RECEIVER_MEMORY_LIMIT_BYTES` where that is set and lower.
- The request timeout ends a slow body and gives its reservation back.
- A gRPC call holds one message, and a second one ends it with `INVALID_ARGUMENT`.

Fluent Forward, GELF and one-way UDP can't answer a 503, so their messages wait, and `receiver_messages_waiting` has how many:

- A Fluent Forward message with a `chunk` waits for room up to `server.connections.frame_timeout_ms`. Then its connection closes with no ack and the sender resends it. One past the cap closes the connection at once.
- A GELF message, or a Fluent Forward one without a `chunk`, waits until there is room, because its sender keeps no copy. One that couldn't fit beside the other waiting messages, whatever else is freed, is dropped after 30 seconds and counted `unavailable`. One past the cap is dropped at once and counted `rejected`. The connection goes on either way.
- One-way UDP records wait the same way, in batches. One with no room even alone is dropped and counted `unavailable`, or `oversize` where it never could fit.

What a pod at the default limit takes is in [resources.md](resources.md).

## Decoded-size limits

- A remote-write request or Vector push past 100,000 records, or holding a protobuf group, is rejected before it decodes: 400 on HTTP, `INVALID_ARGUMENT` on gRPC.
- A push over scalo's protocol past 1,000,000 records and headers is rejected before it decodes with `OUT_OF_RANGE`, and scalo's sender then sends its records one at a time.
- An OTLP export past 100,000 records, or 1,000,000 repeated entries of any kind, gets a 413 or `RESOURCE_EXHAUSTED`.
- A remote-write body whose snappy header claims more than 64 MiB gets a 413, and one that claims more than its own bytes could hold a 400, both before anything is allocated.
- A Fluent Forward message past 1,000,000 values or 67 levels of nesting (the 64-level JSON limit inside the message's three arrays) closes its connection. The scan that finds it reads each byte once.
- A Fluent Forward message past 100,000 entries, 1,000,000 values in its packed entries or 64 MiB of tag copies as JSON text closes its connection where it has a `chunk`, and is dropped alone where it has none.
- A Splunk HEC request past 100,000 events or raw lines, or 64 MiB of JSON text its `host`, `source`, `sourcetype` and `index` add to its raw lines, is rejected with a 400.

---

## Application-Level Hardening

Each HTTP request meets the cheapest refusal first, so a bot scan or an unauthenticated probe costs the least it can. A `/ingest` request passes the timeout, body limit and auth in `src/server/http/mod.rs` before the handler sees it. The memory layer sits ahead of those three and answers as the handler reads the body, so its 503, or 400 past the cap, comes after the refusals in Figure 1.

```mermaid
---
config:
  theme: base
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    actorBkg: "#FFFFFF"
    actorBorder: "#94A3B8"
    actorTextColor: "#0F172A"
    actorLineColor: "#64748B"
    signalColor: "#64748B"
    signalTextColor: "#0F172A"
    noteBkgColor: "#FFFFFF"
    noteBorderColor: "#94A3B8"
    noteTextColor: "#0F172A"
  themeCSS: >-
    .messageText{paint-order:stroke;stroke:#FFFFFF;stroke-width:3px;stroke-linejoin:round}
---
sequenceDiagram
    accTitle: L4 Detail -- HTTP request order
    accDescr: A request passes the timeout, then the body limit, then auth, and each refuses it with 408, 413 or 401 before the handler sees it.
    participant client as Client
    participant timeout as Timeout layer
    participant limit as Body limit
    participant auth as Auth middleware
    participant handler as Ingest handler

    client->>timeout: HTTP request
    opt Request too slow
        timeout-->>client: 408
    end
    timeout->>limit: Forward
    opt Body too large
        limit-->>client: 413
    end
    limit->>auth: Forward
    opt Auth failed
        auth-->>client: 401
    end
    auth->>handler: Forward
```

*Figure 1. L4 Detail -- HTTP request order. The 408, 413 and 401 arrows are the refusals.* Up: [L3 Components -- Receiver](architecture.md#components). Down: L4 Detail -- Ingest answers, below.

The handler answers malformed or non-object JSON with 400. A record missing a required field goes to the DLQ, or gets 400, per `validation.dlq_on_invalid`. In a body where other records were taken, either one goes to the DLQ and the answer is 200. The rest get 200 once Kafka or the DLQ holds them, and 503 when neither confirms in the hold. With `server.acknowledgements` off, a 200 says the records were taken, not that a destination confirmed them.

```mermaid
---
config:
  theme: base
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    actorBkg: "#FFFFFF"
    actorBorder: "#94A3B8"
    actorTextColor: "#0F172A"
    actorLineColor: "#64748B"
    signalColor: "#64748B"
    signalTextColor: "#0F172A"
    noteBkgColor: "#FFFFFF"
    noteBorderColor: "#94A3B8"
    noteTextColor: "#0F172A"
  themeCSS: >-
    .messageText{paint-order:stroke;stroke:#FFFFFF;stroke-width:3px;stroke-linejoin:round}
---
sequenceDiagram
    accTitle: L4 Detail -- Ingest answers
    accDescr: The handler sends the records to Kafka. It answers 200 once they are delivered within the hold, or refused for good and held by the DLQ, and 400 for a record refused for good with no DLQ and no other record taken. It answers 503 when the records are not confirmed in the hold or the DLQ refuses the write.
    participant client as Client
    participant handler as Ingest handler
    participant kafka as Kafka topics

    handler->>kafka: Route to topic
    alt Delivered in the hold
        handler-->>client: 200
    else Refused for good
        handler-->>client: 200 once in the DLQ, 400 with none and nothing else taken
    else Not confirmed, or DLQ refused
        handler-->>client: 503, Retry-After
    end
```

*Figure 2. L4 Detail -- Ingest answers. The arrows to Client are the answers.* Up: [L4 Detail -- HTTP request order](#application-level-hardening).

The IP filter, the per-IP rate limit and the concurrency cap run before the timeout. A listener with client certificates and tokens both required:

```yaml
server:
  max_body_size: 10485760        # 10 MiB, refused before auth
  request_timeout_ms: 30000
  tls:
    enabled: true
    cert_file: "/etc/ssl/receiver.crt"
    key_file: "/etc/ssl/receiver.key"
    ca_files: ["/etc/ssl/ca.crt"]
    client_auth: required        # none, optional, required
  auth:
    mode: both                   # none, header, bearer, mtls, both
    accepted_headers:
      - name: "x-api-key"
        values: ["production-key-1", "production-key-2"]
    bearer:
      secret_source: "vault:secret/data/auth:tokens"
      refresh_interval_secs: 300
```

## Which listener gets which control

`server.ip_filter` runs in every accept loop the receiver owns, so an allowlist written for the `/ingest` senders DROPS syslog, Beats, Fluent Forward, GELF, HEC, remote write, OTLP HTTP, gRPC or OTLP gRPC from any other range. The one-way UDP listener takes it too, and has a filter of its own only when `one_way_udp.listen.ip_filter.mode` is `allowlist` or `denylist`. Each drop counts on `receiver_ip_filter_rejected_total{transport}`, and a one-way UDP packet's on `transport_dropped_total{transport="udp",reason="ip_filter"}`. Widen `cidrs` to cover every sender, or set `mode: disabled` and restrict at the network edge. `server.rate_limit` is a tower layer over an HTTP request, so it
reaches HTTP alone. Each HTTP listener builds a separate governor: the configured
rate is per source IP PER LISTENER, not a receiver-wide total.

`server.rate_limit.requests_per_second` is a rate: the limiter replenishes one
request of the quota every `1/requests_per_second` of a second, with
`server.rate_limit.burst` on top of it.

The limiter keys on the TCP peer, and forwarding headers count from
`server.trusted_proxies`. On Kubernetes, `externalTrafficPolicy: Cluster` (the
default) makes every client behind one node share its budget: set
`externalTrafficPolicy: Local`, or list the fronting proxy as trusted.

| Listener | `server.ip_filter` | `server.rate_limit` | Client authentication |
|---|---|---|---|
| HTTP `/ingest` | yes | yes | `server.auth` |
| Webhook (separate or shared listener) | yes | yes | per-caller secret |
| Windows event collection | yes | yes | a Kerberos ticket in every request, or a certificate in the handshake (`wec.listeners[].identities`) |
| Splunk HEC (TLS and plaintext) | yes | yes | `splunk_hec.auth` |
| Prometheus remote write | yes | yes | `prometheus_rw.auth` |
| OTLP HTTP (4318) | yes | yes | `otlp.auth` |
| OTLP gRPC (4317) | yes | no -- no HTTP layer there | `otlp.auth.mode: bearer`, or `mtls` with `otlp.tls.client_auth: required` |
| gRPC (Vector's protocol and scalo's) | yes | no -- no HTTP layer there | `grpc.auth.mode: bearer`, or `mtls` with `grpc.tls.client_auth: required`. scalo's sender has no token setting, so a receiver or dfe-fetcher signs in with a certificate |
| Syslog UDP / TCP / TLS | yes (per datagram on UDP) | no -- no HTTP request to count | `client_auth: required` on the TLS listener alone. Syslog starts with `syslog.accept_unauthenticated: true` and not otherwise |
| Lumberjack / Beats | yes | no -- no HTTP request to count | `lumberjack.tls.client_auth: required`, or `lumberjack.accept_unauthenticated: true` |
| Fluent Forward | yes | no -- no HTTP request to count | `fluent.tls.client_auth: required`, or `fluent.accept_unauthenticated: true` |
| GELF | yes | no -- no HTTP request to count | `gelf.tls.client_auth: required`, or `gelf.accept_unauthenticated: true` |
| One-way UDP | its own `allowlist` or `denylist`, else yes (per packet) | no -- no HTTP request to count | none -- UDP, restrict by source |
| Flow (NetFlow / sFlow) | `flow.ip_filter` | `flow.rate_limit` | none -- UDP, restrict by source |

An allowlist says where a client may connect from, not who it is, so it is not in
the last column. The opt-out accepts anyone who can reach the port, so pair it
with an allowlist.

The frame timeout runs above TLS, so a client that finishes the handshake and then sends part of a TLS record is not timed. Requiring client certificates (`*.tls.client_auth: required`) closes that path.

---

## K8s Fronting Architecture

When running in Kubernetes, the gateway/ingress layer handles most of what
the application-level hardening above describes. This section covers how to configure it.

**The community `kubernetes/ingress-nginx` reached EOL in March 2026.**
It was announced at KubeCon NA 2025. No further CVE patches, no K8s
compatibility updates. Do not deploy it for further workloads.

The two NGINX ingress controllers are often confused:

| Project | Status |
|---|---|
| `kubernetes/ingress-nginx` (K8s SIG community) | **EOL. No CVE patches.** Chainguard maintains a fork with security fixes alone (EmeritOSS) as a stopgap. |
| `nginxinc/kubernetes-ingress` (F5) | Active. Apache 2.0. NGINX Plus features require JWT license. |
| Envoy Gateway | Active. CNCF project. Gateway API native. Recommended for fresh deployments. |

**Prefer Gateway API (Envoy-based) over Ingress for fresh deployments.**

[Envoy Gateway](https://gateway.envoyproxy.io/) is an implementation
of the Kubernetes Gateway API, built on Envoy Proxy.
Open source, Apache 2.0.

**Security features via CRDs:**

**ClientTrafficPolicy** (downstream -- client-to-Envoy):

```yaml
apiVersion: gateway.envoyproxy.io/v1alpha1
kind: ClientTrafficPolicy
metadata:
  name: dfe-receiver-client-policy
spec:
  targetRefs:
    - group: gateway.networking.k8s.io
      kind: Gateway
      name: dfe-gateway
  connection:
    # Connection limit -- closes new connections when exceeded
    connectionLimit:
      value: 10000
    # Buffer limit per connection
    bufferLimit: 16384
  timeout:
    http:
      # Slowloris protection -- reject if the headers are not in by 5s
      requestHeadersReceivedTimeout: 5s
      # and if the full request is not in by 10s
      requestReceivedTimeout: 10s
```

`requestHeadersReceivedTimeout` sets Envoy's `request_headers_timeout`, which
bounds the header read, and `requestReceivedTimeout` bounds the whole request,
headers and body.

**Rate limiting via BackendTrafficPolicy:**

```yaml
apiVersion: gateway.envoyproxy.io/v1alpha1
kind: BackendTrafficPolicy
metadata:
  name: dfe-receiver-rate-limit
spec:
  targetRefs:
    - group: gateway.networking.k8s.io
      kind: HTTPRoute
      name: dfe-receiver-route
  rateLimit:
    type: Local
    local:
      rules:
        - limit:
            requests: 100
            unit: Second
```

Envoy Gateway supports both **local** (per-proxy-instance, no external deps)
and **global** (shared across replicas via external rate limit service with
Redis) rate limiting. For dfe-receiver, local rate limiting is sufficient
unless running many replicas where per-instance limits are loose.

**HTTPRoute for dfe-receiver:**

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: dfe-receiver-route
spec:
  parentRefs:
    - name: dfe-gateway
  hostnames:
    - "ingest.example.com"
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /
      backendRefs:
        - name: dfe-receiver
          port: 8080
```

[CrowdSec](https://github.com/crowdsecurity/crowdsec) is an open-source,
community-driven IP reputation engine, MIT-licensed and written in Go, with a
community blocklist in its free tier.

**Envoy Gateway integration:** A community [envoy-proxy-crowdsec-bouncer](https://github.com/kdwils/envoy-proxy-crowdsec-bouncer)
exists, written in Go. It works as an Envoy `ext_authz` filter via
a SecurityPolicy:

```yaml
apiVersion: gateway.envoyproxy.io/v1alpha1
kind: SecurityPolicy
metadata:
  name: crowdsec-policy
spec:
  targetRefs:
    - group: gateway.networking.k8s.io
      kind: HTTPRoute
      name: dfe-receiver-route
  extAuth:
    grpc:
      backendRef:
        name: crowdsec-bouncer
        port: 50051
```

**Maturity caveat:** The Envoy bouncer is community-maintained and explicitly
marked "not tested in production." For production, evaluate carefully.
CrowdSec has mature bouncers for Traefik as well and nginx (if using F5's
NGINX Ingress Controller as a transitional option).

Run a **dedicated Envoy Gateway** for dfe-receiver, separate from other
services. A DoS against the ingestion endpoint should not cascade to
dashboards, APIs, or other services.

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: GatewayClass
metadata:
  name: dfe-ingest
spec:
  controllerName: gateway.envoyproxy.io/dfe-ingest-controller

---
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: dfe-gateway
spec:
  gatewayClassName: dfe-ingest
  listeners:
    - name: https
      port: 443
      protocol: HTTPS
      tls:
        mode: Terminate
        certificateRefs:
          - name: ingest-tls
```

This costs the extra resource allocation and prevents cross-service impact.

---

## AWS Fronting Architecture (Cost-Conscious)

**The cardinal rule: cost scales with traffic volume.** At high ingestion
volume, per-GB and per-request charges compound. Every layer that touches
traffic must be evaluated on its cost per GB.

Prices differ by region and change often, so this table names the billing unit. Check the pricing pages under further reading before sizing a deployment.

| Service | Billed on | Notes |
|---|---|---|
| NLB | Per hour, plus capacity units for data processed | Cheaper per GB than ALB. Cross-zone traffic adds a per-GB charge each way. |
| ALB | Per hour, plus capacity units for data and requests | Higher capacity-unit rate than NLB. |
| AWS WAF | Per web ACL, per rule, per million requests | Bot Control adds a further ACL charge and request charges. |
| Shield Standard | Free | L3/L4, no L7. |
| Shield Advanced | Flat monthly fee | Includes WAF. 12-month commitment. |
| CloudFront (pay as you go) | Per GB out, per request, in volume tiers | Tiers cheapen with volume but stay the largest line at ingestion volume. |
| CloudFront (flat-rate plans) | Flat monthly fee with a traffic allowance | Sustained use past the allowance can see delivery adjusted. |
| Cloudflare Free | Flat | Unlimited DDoS mitigation, 5 WAF rules. |
| Cloudflare Pro | Flat per domain | Managed WAF, 20 rules. Not billed per GB of HTTP traffic. |
| Cloudflare Spectrum (TCP) | Per GB, after a small free allowance | Prohibitive at ingestion volume. |
| CrowdSec | Free tier | Community blocklist, K8s native. |

CloudFront is a CDN, built to **serve** content. Pay-as-you-go pricing is per GB, the largest line at ingestion volume. Every POST pays the edge-to-origin hop, and the caching and edge compute go unused.

The one exception: AWS WAF attaches to CloudFront, an ALB or API Gateway, never an NLB, so needing AWS WAF can make CloudFront the intermediary. Question whether you need AWS WAF at all (below).

On AWS, senders reach the receiver through Cloudflare, an NLB and Envoy Gateway.

```mermaid
---
config:
  theme: base
  look: neo
  fontFamily: Inter, -apple-system, Segoe UI, Roboto, Helvetica, Arial, sans-serif
  flowchart:
    curve: linear
    nodeSpacing: 40
    rankSpacing: 64
    padding: 18
    wrappingWidth: 280
    htmlLabels: true
  elk:
    preset: modelOrder
    nodePlacementStrategy: BRANDES_KOEPF
    nodePlacementAlignment: BALANCED
  themeVariables:
    fontSize: 15px
    lineColor: "#64748B"
    primaryTextColor: "#0F172A"
    nodeBorder: "#334155"
    clusterBorder: "#0072B2"
    edgeLabelBackground: "#FFFFFF"
  themeCSS: >-
    p{margin:0}
    .node[data-look] rect,.node[data-look] path,.node[data-look] polygon,.node[data-look] .outer-path{filter:drop-shadow(0 1px 2px rgba(15,23,42,.10)) drop-shadow(0 6px 14px rgba(15,23,42,.10))}
    .node rect{rx:10px;ry:10px}
    .cluster rect{rx:16px;ry:16px}
    .node .label div{min-width:150px}
    .node.decision .label div{min-width:0}
    .cluster[data-look] rect{filter:none}
    .nodeLabel{line-height:1.35}
    .nodeLabel b{font-weight:600;font-size:15px;letter-spacing:-0.01em}
    .nodeLabel span{font-size:12.5px;font-weight:400;color:#334155}
    .cluster-label span.nodeLabel{display:inline-block;background:#FFFFFF;color:#0B2A3F;border:1.5px solid #0072B2;border-radius:999px;padding:2px 12px;font-size:11.5px;font-weight:700;letter-spacing:.09em;text-transform:uppercase}
    .flowchart-link{stroke-width:1.75px}
    .labelBkg{background:transparent!important}
    span.edgeLabel{display:inline-block;background:#FFFFFF!important;color:#1E293B;border:1px solid #94A3B8;border-radius:999px;padding:2px 10px;font-size:12px;font-weight:500}
    span.edgeLabel p{background:transparent!important}
    span.edgeLabel:empty{display:none}
    .label-icon{width:20px;height:20px;vertical-align:-4px;margin-right:6px}
    .icon-shape path[stroke-width="0"][fill="none"]{fill:#FFFFFF;stroke:#FFFFFF;stroke-width:12px;stroke-linejoin:round}
    .icon-shape p{background:transparent!important;color:#0F172A}
    .ingest .label-icon{color:#0E8A7D}
    .xform .label-icon{color:#7B4FB0}
    .load .label-icon{color:#0072B2}
    .bus .label-icon{color:#A8517F}
    .store .label-icon{color:#00785A}
    .ui .label-icon{color:#D9480F}
    .ext .label-icon{color:#64748B}
---
flowchart TB
    accTitle: L4 Detail -- AWS fronting
    accDescr: Senders reach the Cloudflare proxy, which forwards to an AWS NLB, then through the Kubernetes Service to Envoy Gateway, then to the receiver. Envoy Gateway asks the CrowdSec bouncer about each client.

    subgraph path["Request path"]
        direction TB
        subgraph EDGE["In front of the cluster"]
            direction LR
            senders("<b>Senders</b>")
            cloudflare("<b>Cloudflare proxy</b>")
            nlb("<b>AWS NLB</b>")
            senders --> cloudflare --> nlb
        end
        subgraph K8S["In the cluster"]
            direction LR
            envoy("<b>Envoy Gateway</b>")
            receiver("<b>dfe-receiver</b>")
            crowdsec("<b>CrowdSec bouncer</b>")
            envoy -->|requests| receiver
            envoy -.->|IP check| crowdsec
        end
        EDGE -->|Kubernetes Service| K8S
    end
  class senders,cloudflare,nlb,envoy,crowdsec ext
  class receiver ingest
  classDef ext fill:#F4F6F8,stroke:#94A3B8,stroke-width:1.5px,stroke-dasharray:5 4,color:#0F172A
  classDef ingest fill:#FFFFFF,stroke:#0E8A7D,stroke-width:3px,color:#0F172A
  classDef xform fill:#FFFFFF,stroke:#7B4FB0,stroke-width:3px,color:#0F172A
  classDef load fill:#FFFFFF,stroke:#0072B2,stroke-width:3px,color:#0F172A
  classDef bus fill:#FFFFFF,stroke:#A8517F,stroke-width:3px,color:#0F172A
  classDef store fill:#FFFFFF,stroke:#00785A,stroke-width:3px,color:#0F172A
  classDef ui fill:#FFFFFF,stroke:#D9480F,stroke-width:3px,color:#0F172A
  classDef decision fill:#FFFFFF,stroke:#9A6700,stroke-width:3px,color:#0F172A
  classDef error fill:#FFFFFF,stroke:#C2410C,stroke-width:3px,color:#0F172A
  classDef control fill:#FFFFFF,stroke:#334155,stroke-width:3px,color:#0F172A
  classDef part fill:#FFFFFF,stroke:#94A3B8,stroke-width:1.5px,color:#0F172A
  style path fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style EDGE fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
  style K8S fill:none,stroke:#0072B2,stroke-width:1.5px,stroke-dasharray:6 4
```

*Figure 3. L4 Detail -- AWS fronting. Everything but dfe-receiver is outside DFE, and the IP check is the ext_authz call.* Up: [dfe-receiver documentation](README.md).

What each layer stops is in the [defence-in-depth table](#defence-in-depth-summary). The recurring charges are the flat Cloudflare plan and the NLB's hours and data, and Envoy Gateway and CrowdSec are open source. The "just use AWS" approach (ALB, AWS WAF, Shield Standard) bills ALB hours and data plus WAF per ACL, rule and request, and Bot Control costs extra. Price both against the expected traffic and the rules you enable.

AWS WAF is the right choice when:

- Compliance needs AWS-native security controls
- You need deep integration with AWS services (API Gateway, AppSync)
- You're on Shield Advanced, which includes WAF

AWS WAF is **overkill** when:

- Cloudflare (or similar) handles L7 filtering upstream
- Your traffic is API/machine-to-machine (not browsers, less attack surface)
- You have rate limiting + auth at the application/gateway layer
- Cost is a major constraint

**For dfe-receiver specifically:** The traffic is structured JSON from known
agents (Vector, Beats, etc.), not browser traffic. The attack surface is
narrower than a typical web app. Cloudflare + Envoy Gateway rate limiting +
application auth covers the 80/20.

## AWS Variants, Non-HTTP Protocols and the NLB

| Variant | Path | Cost driver | Protection | Suitable for |
|---|---|---|---|---|
| A: minimum viable | Internet -> NLB -> K8s Service -> dfe-receiver | the NLB base charge | application-level (auth, body limits, timeouts) | dev, staging, internal networks |
| B: production standard | Internet -> Cloudflare -> NLB -> Envoy Gateway -> dfe-receiver | NLB data processing, plus a flat Cloudflare plan | DDoS, WAF, rate limiting, IP reputation, auth | most production deployments |
| C: high security, compliance | Internet -> CloudFront + AWS WAF -> ALB -> Envoy Gateway -> dfe-receiver | CloudFront data transfer dominates | the AWS-native stack | regulated industries, AWS-mandated controls |
| D: maximum protection | Internet -> Cloudflare Enterprise -> NLB -> Envoy Gateway + CrowdSec -> dfe-receiver | a Cloudflare Enterprise contract | a dedicated DDoS team, custom WAF rules, an SLA | SLA-bound production |

**Most cloud WAF/CDN services handle HTTP/HTTPS traffic and nothing else.** dfe-receiver's
TCP protocols need different treatment.

| Protocol | Port | Transport | Fronting Option |
|---|---|---|---|
| HTTP/HTTPS | 8080 | HTTP | Cloudflare + NLB/ALB, with an Origin Rule to 8080 |
| gRPC | 6000 | HTTP/2 | NLB. Cloudflare needs a TLS, HTTP/2 endpoint on 443 |
| OTLP gRPC | 4317 | HTTP/2 | NLB. Cloudflare needs a TLS, HTTP/2 endpoint on 443 |
| OTLP HTTP | 4318 | HTTP | Cloudflare + NLB/ALB, with an Origin Rule to 4318 |
| Splunk HEC | 8088 | HTTP | Cloudflare + NLB/ALB, with an Origin Rule to 8088 |
| Prometheus RW | 9091 | HTTP | Cloudflare + NLB/ALB, with an Origin Rule to 9091 |
| Webhook (separate listener) | 8090 | HTTP | Cloudflare + NLB/ALB, with an Origin Rule to 8090 |
| Windows event collection | 5986, and 5987 for certificates | TLS | NLB that passes TLS through. A host signs in against the certificate the receiver itself gives it |
| Lumberjack | 5044 | TCP | NLB, no L7 proxy |
| Syslog UDP | 514 | UDP | NLB, no L7 proxy |
| Syslog TCP | 514 | TCP | NLB, no L7 proxy |
| Syslog TLS | 6514 | TCP+TLS | NLB, no L7 proxy |
| Fluent | 24224 | TCP | NLB, no L7 proxy |
| GELF | 12201 | TCP | NLB, no L7 proxy |
| One-way UDP | 7400 | UDP | None. Keep it on the one-way link |
| Flow (NetFlow, IPFIX, sFlow) | 2055 / 4739 / 6343 | UDP | NLB, no L7 proxy |

Cloudflare proxies its listed ports and no others. 8080 is one of its HTTP ports, HTTPS takes 443, 2053, 2083, 2087, 2096 and 8443, and no other receiver port is listed. A sender reaches Cloudflare on a listed port, and an Origin Rule's destination port override, which every plan has, forwards to the receiver's port. gRPC through Cloudflare needs gRPC turned on for the zone and an endpoint on 443 with TLS and HTTP/2 advertised over ALPN. The deployment contract marks the gRPC port internal, so the load balancers dfe-infra renders leave it out.

**For TCP protocols:**

- NLB handles L4 load balancing natively (TCP/UDP/TLS)
- No L7 inspection, no WAF, no rate limiting at this layer
- **Defence-in-depth:** Application-level auth + TLS + connection limits
  are the primary protections for these protocols
- Consider: mTLS for Beats/syslog/fluent clients (known agent fleet)
- Consider: IP allowlisting for TCP protocols (senders are usually known)

**Cloudflare Spectrum** proxies arbitrary TCP/UDP but is billed per GB after a
tiny free allowance. At ingestion volume, this is prohibitively expensive
and not recommended.

**In a DFE deployment, do not write this Service by hand.** dfe-infra renders the receiver's public door from `exposure.groups.ingest` (`dfe-infra/docs/ingest-edge.md`). With door `loadbalancer` it renders one load balancer for the TCP ports and one for UDP, plus an ingest NetworkPolicy, and none of these until the allow list names someone. The allow list becomes each load balancer's `loadBalancerSourceRanges`, a `/0` in it marks the Service `dfe.hyperi.io/ingest-fence: allow-all`, and on AWS `exposure.public.eipAllocations` pins Elastic IPs per subnet. The Service below is for running the receiver without dfe-infra.

**Same-AZ targeting:** To avoid the per-GB cross-zone data charge, configure
the NLB target group to use same-AZ routing. This needs your receiver
pods to be spread across AZs (which they should be for HA anyway).

```yaml
# Kubernetes Service annotation for NLB
apiVersion: v1
kind: Service
metadata:
  name: dfe-receiver
  annotations:
    service.beta.kubernetes.io/aws-load-balancer-type: "external"
    service.beta.kubernetes.io/aws-load-balancer-nlb-target-type: "ip"
    service.beta.kubernetes.io/aws-load-balancer-scheme: "internet-facing"
    # Disable cross-zone to avoid the per-GB cross-zone data charge
    service.beta.kubernetes.io/aws-load-balancer-attributes: "load_balancing.cross_zone.enabled=false"
spec:
  type: LoadBalancer
  ports:
    - name: http
      port: 8080
      targetPort: 8080
      protocol: TCP
    - name: grpc
      port: 6000
      targetPort: 6000
      protocol: TCP
    - name: beats
      port: 5044
      targetPort: 5044
      protocol: TCP
    # ... additional ports
```

---

## Defence-in-Depth Summary

The layers, outer to inner:

| Layer | Component | What it does | What it stops |
|---|---|---|---|
| DNS and proxy | Cloudflare, proxy mode | L3/L4/L7 DDoS mitigation, WAF rules (5 on Free, 20 on Pro), IP reputation, bot mitigation | Volumetric DDoS and known-bad addresses |
| Cloud load balancer | AWS NLB, same-AZ targets | L4 load balancing, a static IP for the Cloudflare origin, health checks | Traffic reaching a pod that is down |
| Kubernetes gateway | Envoy Gateway | Rate limits, connection limits, request timeouts | Rate abuse, slow clients, connection floods |
| Community reputation | CrowdSec, through Envoy's ext_authz | The community blocklist | Addresses other sites have seen attacking |
| Application | dfe-receiver | Auth, body limit, timeouts, concurrency cap, 503 backpressure, JSON validation | Unauthorised senders and malformed or oversized input |
| Transport | TLS and mTLS | Encryption and client certificates | Eavesdropping and impersonation |
| Downstream | Circuit breaker and backpressure in front of Kafka | Shedding load the destinations cannot take | A destination outage cascading back up |

---

Deployment-time fronting:

| Layer | Component | When to Deploy |
|---|---|---|
| Envoy Gateway ClientTrafficPolicy | Connection limits + request timeout CRDs | Any K8s deployment |
| Envoy Gateway BackendTrafficPolicy | Rate limiting CRDs | Production K8s |
| Cloudflare DNS proxy | DNS config change | Internet-facing deployments |
| CrowdSec + Envoy ext_authz bouncer | Helm + SecurityPolicy CRDs | High-security deployments |

---

Further reading:

Axum and Tower:

- [axum Slowloris issue #2741](https://github.com/tokio-rs/axum/issues/2741)
- [axum idle connection timeout discussion #2938](https://github.com/tokio-rs/axum/discussions/2938)
- [axum connection limit discussion #2561](https://github.com/tokio-rs/axum/discussions/2561)
- [tower-governor (rate limiting)](https://github.com/benwis/tower-governor)
- [axum-server-timeout example](https://github.com/josecelano/axum-server-timeout)

Kubernetes ingress and gateway lifecycle:

- [Ingress NGINX Retirement announcement (K8s blog)](https://kubernetes.io/blog/2025/11/11/ingress-nginx-retirement/)
- [F5 NGINX Ingress Controller (Apache 2.0)](https://blog.nginx.org/blog/the-ingress-nginx-alternative-open-source-nginx-ingress-controller-for-the-long-term)
- [Ingress NGINX EOL analysis](https://medium.com/@h.stoychev87/nginx-ingress-end-of-life-2026-f30e53e14a2e)
- [Fastly on Chainguard EmeritOSS fork](https://www.fastly.com/blog/ingress-nginx-controller-kubernetes-retires-where-to-go-from-here)

Envoy Gateway:

- [Envoy Gateway docs](https://gateway.envoyproxy.io/)
- [ClientTrafficPolicy](https://gateway.envoyproxy.io/latest/tasks/traffic/client-traffic-policy/)
- [Connection Limit](https://gateway.envoyproxy.io/docs/tasks/traffic/connection-limit/)
- [Rate Limiting concepts](https://gateway.envoyproxy.io/latest/concepts/rate-limiting/)
- [Global Rate Limit task](https://gateway.envoyproxy.io/docs/tasks/traffic/global-rate-limit/)
- [GH #2598 -- timeouts in ClientTrafficPolicy](https://github.com/envoyproxy/gateway/issues/2598)
- [Envoy timeout configuration](https://www.envoyproxy.io/docs/envoy/latest/faq/configuration/timeouts)

AWS pricing:

- [AWS ELB pricing](https://aws.amazon.com/elasticloadbalancing/pricing/)
- [AWS WAF pricing](https://aws.amazon.com/waf/pricing/)
- [AWS CloudFront pricing](https://aws.amazon.com/cloudfront/pricing/)
- [NLB cross-zone data transfer costs](https://aws.amazon.com/blogs/networking-and-content-delivery/exploring-data-transfer-costs-for-aws-network-load-balancers/)
- [AWS Load Balancer Controller Service annotations](https://kubernetes-sigs.github.io/aws-load-balancer-controller/latest/guide/service/annotations/)

Cloudflare:

- [Cloudflare network ports](https://developers.cloudflare.com/fundamentals/reference/network-ports/)
- [Cloudflare gRPC connections](https://developers.cloudflare.com/network/grpc-connections/)
- [Cloudflare Origin Rules](https://developers.cloudflare.com/rules/origin-rules/)
- [Cloudflare plans](https://www.cloudflare.com/plans/)
- [Cloudflare Pro features](https://www.cloudflare.com/plans/pro/)
- [Cloudflare Spectrum pricing](https://support.cloudflare.com/hc/en-us/articles/360041721872-Billing-for-Spectrum)
- [Cloudflare vs AWS WAF comparison](https://inventivehq.com/blog/cloudflare-vs-aws-shield-vs-azure-ddos-vs-google-cloud-armor-web-security-comparison)

Open-source security:

- [CrowdSec](https://github.com/crowdsecurity/crowdsec)
- [CrowdSec Envoy bouncer](https://github.com/kdwils/envoy-proxy-crowdsec-bouncer)
- [CrowdSec + Envoy blog post](https://blog.kyledev.co/posts/wring-a-crowdsec-envoy-proxy-bouncer/)
- [CrowdSec K8s protection blog](https://blog.kyledev.co/posts/protecting-internet-facing-apps/)
