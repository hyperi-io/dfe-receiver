# One-way UDP

For senders on a network with no path back, such as a data diode. Off by default. The sender is scalo's `transport-udp`, one JSON record a payload, and each record is handled as one sent to `/ingest` is.

Sender, an application on scalo's transport layer:

```yaml
transport:
  output:
    type: udp
    delivery: none
    udp:
      address: 192.0.2.10:7400
      sender: site-a
```

Receiver:

```yaml
destinations:
  default: loader
loader:
  transport: grpc
  grpc_endpoint: http://dfe-loader:6000
one_way_udp:
  enabled: true
  listen:
    address: 0.0.0.0:7400
    ip_filter: {mode: allowlist, cidrs: [192.0.2.0/24]}
ingest_bindings:
  listeners:
    one_way_udp:
      orgs: [netops]
```

`listen` takes scalo's `udp.listen` keys. The org comes from the listener's binding. As on `/ingest`, under `routing.source_org_id: allow` a binding with several orgs lets a record name one of them in `_org_id`. The sender name and record headers are dropped.

A change under `one_way_udp`, `enabled` included, needs a restart. So does a changed `server.ip_filter` where the listener takes it, though a bind after a receive error reads it again.

Unless `max_in_flight_bytes` is set, it comes from the memory limit, and the receiver doesn't start if four messages of `max_message_bytes` don't fit in it. A byte limit over half the most one request may take (`server.max_request_memory`) stops the start too.

`listen.max_sessions` is 2,000 by default, which holds 1,000 senders with room for a restart of each. For more, set it to twice the number of senders.

## What isn't promised

- Nothing is confirmed, and nothing is signed or encrypted. `ip_filter` (else `server.ip_filter`) is the only check on who sends, so use a network where every host is trusted.
- The repair covers 5% of packets lost at random together with one gap of the sender's `burst_packets` (100). On default settings the chance it fails is under 1 in 5,000. Past that loss, whole messages are lost.
- A record can arrive twice after the destination has stalled.
- At shutdown the listener has 3 seconds to hand on the records it holds. Those left are counted under `reason="shutdown"` and logged once (`One-way UDP records dropped`), though one the destination was already taking may still arrive.
- A receiver that is killed loses the messages it had read and not yet delivered. A sender heard late by the next one counts none of them.
- Records still queued for a stalled destination once the shutdown flush ends are lost and logged (`queued records were not delivered`). With `buffer.spillover.enabled`, those in the spool stay for the next start.

## What to watch

- `udp_records_lost_total` and `udp_messages_total{outcome}`: `lost`, `incomplete`, `refused` or `corrupt` mean records didn't arrive. After a restart the lost count includes messages the last process delivered, so read it as a sign to look and not as a number of records.
- `transport_dropped_total{transport="udp",reason}`: packets turned away. `kernel` means the host is too slow or its buffer too small, and `ip_filter` a sender the filter refused.
- `receiver_records_dropped_total{transport="one_way_udp",reason}`: records the receiver took and couldn't deliver.
- `receiver_messages_waiting{transport="one_way_udp"}`: batches waiting for memory, while the listener reads no more.
- `udp_sessions`: senders now. One never heard counts nowhere, so alert on this.
- `udp_sessions_ended_total{tail="unknown"}`: senders that stopped with messages the receiver may not know of.
- `udp_sessions_joined_late_total`: senders already under way when first heard, as after a restart here.

[metrics.md](metrics.md) has every label.

[tests/one_way_udp_agents](../tests/one_way_udp_agents/run.sh) runs 50 hyperi-agents against a receiver image. At 50% packet loss that starts once every agent is heard and ends before they stop, each record sent is delivered or in `udp_records_lost_total`.

While the pipeline can't take records, the listener stops reading and scalo counts what it refuses.

## Socket buffer

`listen.recv_buffer_bytes` defaults to 8 MiB. Linux grants at most `net.core.rmem_max`, and the receiver warns when it gets less, so set on the host:

```sh
sysctl -w net.core.rmem_max=8388608
```
