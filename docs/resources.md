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

Two bounds decide it, and both follow the memory limit:

- The memory guard counts 85% of the pod's limit, 435 MiB at the default. Each request reserves from that as its body arrives, and what it will take before it is parsed.
- A listener holds a quarter of that in unanswered rows, 108 MiB at the default.

So memory follows the rows a batch becomes, and an OTLP row has its resource's attributes in it. The figures below are OTLP exports in HyperDX mode, with a resource of 30 Kubernetes attributes and a long command line. Each row is about 5 KB. The container had the default memory limit and 4 CPUs, and each sender sent six batches and waited as `Retry-After` asked.

| Batch | Senders at once | Highest charged | Highest resident | Waits a run |
|---|---:|---:|---:|---:|
| 1,000 records | 16 | 336 MiB | 359 MiB | 30 to 72 |
| 8,192 records | 4 | 386 MiB | 409 MiB | 9 to 28 |
| 8,192 records | 16 | 387 MiB | 410 MiB | 138 to 171 |

The first two rows are 12 and 6 runs of logs, traces and metrics, the last is 4 runs of logs. A wait is a 503, or a connection closed before the whole body was sent. Every record arrived once in every run.

The kernel kills a pod on the charged figure ([memory.max](https://docs.kernel.org/admin-guide/cgroup-v2.html)). The pass mark is 480 MiB charged and under 512 MiB resident. Resident also has the mapped binary, about 35 MiB. The kernel charges the pod for the part of it the pod read first, 16 to 29 MiB in three runs, and can drop those pages before it kills.

## What a connection takes

The kernel charges the pod for bytes a connection has received and the receiver hasn't read. The memory guard can't refuse those. So every TCP listener fixes each connection's receive buffer at 128 KiB, which the kernel counts as up to 256 KiB. The default limit leaves 77 MiB above the guard, enough for about 300 connections with full buffers.

An open HTTP connection takes about 18 KiB more, which the guard sees but can't refuse, so 5,000 of them take 90 MiB. A request waiting for its body takes about 8 KiB and reserves 16 KiB.

`server.connections.max_per_listener` is 10,000 by default and doesn't follow the memory limit. A buffer stays close to empty while the receiver keeps up, so most pods never meet the difference. A pod with thousands of senders, or with hundreds that can all be slow at once, needs a higher memory limit or a lower cap.

The buffer also bounds how fast one connection goes over a long link. These are 10 MB bodies to `/ingest` on one connection, the median of 3 runs:

| Round trip | 128 KiB buffer | Kernel's own sizing |
|---|---|---|
| Loopback | 248 MB/s | 255 MB/s |
| 50 ms | 3.1 MB/s | 50 MB/s |

A sender a long way off needs several connections.

## What a sender sees past that

- No room yet: 503 with `Retry-After`, or `UNAVAILABLE` on gRPC. The sender keeps the batch and sends it again.
- One batch past `server.max_request_memory`: 400, or `INVALID_ARGUMENT`, for good. Send smaller batches or raise the pod's memory limit.
- One batch with nothing else under way that still doesn't fit: the answer is to retry for the 2 seconds freed memory may take to go back. The receiver then takes the batch if that keeps the pod 32 MiB under its limit. The 32 MiB is for the binary's own pages. Past that the answer is still to retry. Only a batch an idle receiver couldn't hold gets the 400 above, with its size and the limit logged. Under traffic a batch like that can get a 503 first.

Smaller batches from more senders wait less than a few large ones. A batch of more than 16 MiB of rows goes to the loader in several calls, and a call the loader doesn't take makes the sender send the whole batch again ([delivery.md](delivery.md)).

## What an idle receiver gives back

jemalloc hands freed memory back to the kernel about a second after a batch ends, with no traffic needed. `_RJEM_MALLOC_CONF` on the container overrides the built-in setting.
