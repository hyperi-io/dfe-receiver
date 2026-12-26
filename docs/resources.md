<!--
  Project:      dfe-receiver
  File:         docs/resources.md
  Purpose:      Memory and CPU target, limit and measured peak
  Language:     Markdown

  License:      BUSL-1.1
  Copyright:    (c) 2026 HYPERI PTY LIMITED
-->

# Resources

The deployment contract (`contract` in `src/deployment.rs`) sets the receiver's requests and limits, and the released chart takes them from it.

| | CPU | Memory |
|---|---|---|
| Target (request) | `200m` | `256Mi` |
| Fail limit (limit) | `1` | `512Mi` |

## What a pod takes at once

Four bounds decide how much a pod takes, and each follows the memory limit:

- The memory guard counts 85% of the pod's limit, 435 MiB at the default. A request reserves from that what it will take before it is parsed, and one over 64 KiB reserves its body as it arrives.
- Past 80% of that, 348 MiB at the default, the listeners take no new request until memory falls.
- One request takes at most `server.max_request_memory`, three quarters of the guard's figure by default.
- A listener holds a quarter of the guard's figure in unanswered rows, 108 MiB at the default.

So memory follows the rows a batch becomes, and an OTLP row has its resource's attributes in it. These are the peaks at the default memory limit with 4 CPUs, for OTLP rows of about 5 KB in HyperDX mode:

| Load at once | Charged (MiB) | Resident (MiB) | Waits a run |
|---|---:|---:|---|
| 1,000 records, 16 senders | 336 | 359 | 30 to 72 |
| 8,192 records, 4 senders | 386 | 409 | 9 to 28 |
| 8,192 records, 16 senders | 387 | 410 | 138 to 171 |

A wait is a 503, or a connection closed before the whole body was sent. Every record arrived once in every run.

Charged is what the kernel counts against the pod's limit ([memory.max](https://docs.kernel.org/admin-guide/cgroup-v2.html)) and kills it on, so size the limit from that column. Resident also has the mapped binary, about 35 MiB. The kernel charges the pod for the part of the binary the pod read first, and can drop those pages before it kills.

## What a connection takes

The kernel charges the pod for bytes a connection has received and the receiver hasn't read. The memory guard can't reject those. So every TCP listener fixes each connection's receive buffer at 128 KiB, which the kernel counts as up to 256 KiB.

**The default connection cap can kill a small pod.** `server.connections.max_per_listener` is 10,000 whatever the memory limit, and the default pod has room above the guard for about 300 full buffers. More than that at once and the kernel kills it. Set the cap to fit the pod:

| Pod limit | Spare (MiB) | Connections |
|---|---:|---:|
| `512Mi` | 77 | 300 |
| `1Gi` | 154 | 600 |
| `2Gi` | 307 | 1,200 |
| `4Gi` | 614 | 2,400 |

Spare is the room above the guard, and the last column is how many full buffers fit in it. The cap is for each listener, so divide that by the TCP listeners enabled. A pod that needs more senders needs a higher memory limit, or a load balancer in front that holds the connections.

An open HTTP connection takes about 18 KiB more, so 5,000 of them take 90 MiB. The guard sees that memory but can't reject it. A request waiting for its body takes about 8 KiB and reserves 16 KiB.

## How fast one connection goes

The buffer bounds one connection's speed over a long link. For 10 MB bodies to `/ingest`:

| Round trip | 128 KiB buffer | Kernel's own sizing |
|---|---|---|
| Loopback | 248 MB/s | 255 MB/s |
| 50 ms | 3.1 MB/s | 50 MB/s |

A sender a long way off needs several connections.

## What a sender sees when memory runs out

- No room yet: 503 with `Retry-After`, or `UNAVAILABLE` on gRPC. The sender keeps the batch and sends it again.
- A batch past `server.max_request_memory`, or one an idle receiver couldn't hold: 400, or `INVALID_ARGUMENT`. Send smaller batches or raise the pod's memory limit. Under traffic the second can get a 503 first.
- A batch that doesn't fit with nothing else under way: 503 for the 2 seconds freed memory may take to go back. The receiver then takes the batch if that keeps the pod 32 MiB under its limit, which is room for the binary's own pages. Past that the answer is a 503 where an idle receiver could take it, and a 400 or `INVALID_ARGUMENT` where it couldn't.
- Raw TCP has no such answer, so its messages wait, their connection closes, or they are dropped and counted on `receiver_records_dropped_total` ([hardening.md](hardening.md#request-memory)).

Smaller batches from more senders wait less than a few large ones. A batch of more than 16 MiB of rows goes to the loader in several calls, and a call the loader doesn't take makes the sender send the whole batch again ([delivery.md](delivery.md)).

## What an idle receiver gives back

jemalloc hands freed memory back to the kernel about a second after a batch ends, with no traffic needed. `_RJEM_MALLOC_CONF` on the container overrides the built-in setting.
