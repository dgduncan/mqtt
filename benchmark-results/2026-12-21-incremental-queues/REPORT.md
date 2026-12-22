# Incremental offline queues on local Kubernetes

21 December 2026 · MQTT `codex/distributed-storage-limits`

For sessions with `MaxQueuedBytes` set, appending a 512-byte message to
a queue at depth 257–512 now sends **1,137 bytes** to Valkey on average
per timed operation, down from **355,046 bytes**. Median throughput at this
depth increased **25.5×**. Both builds applied the same 16 MiB quota.

## Direct comparison

| Workload | Before/s | After/s | Before p99 | After p99 | Valkey bytes/op before | After |
|---|---:|---:|---:|---:|---:|---:|
| Live QoS 1 | 31,607 | 31,523 | 0.526 ms | 0.477 ms | 2,136 | 1,340 |
| Offline 1–64 | 17,898 | 60,726 | 1.506 ms | 0.438 ms | 30,567 | 1,135 |
| Offline 65–256 | 6,353 | 72,225 | 3.713 ms | 0.387 ms | 148,521 | 1,137 |
| Offline 257–512 | 3,023 | 77,160 | 6.630 ms | 0.327 ms | 355,046 | 1,137 |
| 64 KiB before cap | 509 | 5,277 | 14.541 ms | 0.996 ms | 1,796,975 | 87,845 |
| 64 KiB crossing cap | 316 | 12,931 | 17.173 ms | 0.541 ms | 3,755,416 | 13,357 |
| 64 KiB full, all refused | 347 | 19,300 | 12.527 ms | 0.403 ms | 3,768,560 | 212 |

Rates are operations per second across all publishers. The first four rows
used ten tenants, each with one publisher and subscriber. Live traffic
crossed brokers. Offline traffic targeted a local persistent subscriber.
Depth is per session. Each 64 KiB run used one tenant with three publishers
and three offline subscribers distributed across the brokers.

In each 64 KiB run both builds admitted 126 of 300 copies, charged
16,687,188 bytes and refused 174 copies. The last 120 attempts all hit the cap.
The last row measures how quickly the broker declined that work. No new
messages were stored in that phase. The first refusal can still transmit one
packet. Subsequent refusals use a small charge check. A successful check
must still pass atomic admission when writing the packet.

## Effect on other tenants

The original benchmark saw 3.363 ms p99 and 284.44 MB/s of total Valkey
input in the busy phase. This run measured **0.911 ms** and **1.47 MB/s**.
Within this run, the median healthy p99 rose from 0.810 ms idle to 0.911 ms
busy (+12.5%). The 10% target for each tenant remains open. The two phases
had nearly identical p95 latency, 0.589 ms and 0.593 ms. All healthy
deliveries arrived in less than 25 ms, including scheduling delay.

Each short phase provided 240 samples per healthy tenant. Pairs with an
idle phase first showed larger differences. The numbers below are per-run
p99s of all healthy deliveries. The last column compares each tenant with
itself.

| Pair | First phase | Idle p99 | Busy p99 | Change | Tenants at or above 10% increase |
|---|---|---:|---:|---:|---:|
| 1 | Idle | 0.822 ms | 1.267 ms | +54.1% | 8/9 |
| 2 | Busy | 0.797 ms | 0.842 ms | +5.6% | 2/9 |
| 3 | Idle | 0.721 ms | 0.980 ms | +35.8% | 8/9 |
| 4 | Busy | 0.826 ms | 0.752 ms | -8.9% | 0/9 |

The comparison repeated the [original full-queue test](../2026-12-21-distributed-storage/REPORT.md#impact-on-nine-other-tenants).
Nine healthy tenants sent retained QoS 1 at 40/s per tenant. The tenth
tenant kept three offline sessions full. In busy phases its three publishers
each attempted 25 deliveries/s with 64 KiB payloads. Every healthy message
was checked for tenant and sequence. All 17,280 arrived in order. All
1,800 additional queued copies were refused with no change to the charge.
The 10% test compares each healthy tenant to itself within one pair.

### Longer latency check

The two [longer comparisons](extended.jsonl) used 25-second phases with 1,000
samples per healthy tenant. All 36,000 healthy deliveries arrived in order
and all 3,750 extra queued copies were refused. These follow-up results are
separate from the four short trials.

| Pair | First phase | Idle p99 | Busy p99 | Change | Tenants at or above 10% increase |
|---|---|---:|---:|---:|---:|
| 1 | Idle | 0.825 ms | 0.733 ms | -11.2% | 0/9 |
| 2 | Busy | 0.764 ms | 0.749 ms | -2.0% | 1/9 |

The single miss in the longer runs rose from 0.707 ms to 0.796 ms
(+12.5%). Aggregate latency improved in both pairs, but the per-tenant
target still needs verification on dedicated nodes.

To reproduce these two pairs, set `samples = 1000` and `burst = 625` in the
[neighbor test](../2026-12-21-distributed-storage/local_neighbors_test.go.txt).
At the start of each phase, call `Sync(ctx)` on all healthy and pressure hooks
before starting the timer to refresh their 30-second usage leases.

## Implementation and verification

The [store](../../cluster/queue_store.go) updates a single packet, its
replay links, the session charge and the tenant charge under the same
ownership epoch. The broker rebuilds the queue for ownership changes and
outage repair. Ordinary acknowledgements, expiry and metadata changes
avoid sending the backlog. Read the [upgrade notes](../../cluster/MULTITENANCY.md#incremental-offline-queues)
before changing an existing capped cluster.

- The full MQTT suite passed with `go test -mod=readonly -race -count=1 -timeout 12m ./...`
  and `go vet ./...`. Relay's cell, ACL and hook race tests passed against
  the fork in a temporary checkout. Relay's dependency pin was unchanged.
- The [incremental queue tests](../../cluster/queue_store_test.go), storage
  limit tests and selected recovery and replay tests passed twice in a pod
  with Valkey 8.1.13. Outage tests used an in-memory store for fault injection.
- Three separate broker processes passed listener, quota, session takeover
  and recovery tests. Two tenants shared a client ID and recovered distinct
  queued messages after all brokers were killed without draining. A second
  group wrote the messages with the previous build, upgraded all brokers,
  restarted again and replayed both messages.
- All nine scenarios in the separate five-node Docker chaos suite passed,
  including partitions, leader failure, network loss and rolling restart.
  The disposable copy used unique resource names and loopback host ports.
  That suite exercises the general broker cluster.
- The separate QoS 0 flood test passed delivery and enforcement assertions.
  All nine healthy tenants exceeded the 10% relative p99 target in that run,
  with p99s of 0.222–0.494 ms under enforcement.

## Method and data

Three pairs used the local working tree immediately before and after the queue
change. Both already contained distributed storage guardrails. The comparison
order was before/after, after/before, before/after. Each row reports medians
of the three run-level rates, p99s and Valkey input bytes per operation.
The timed queue writes include PINGRESP after PUBACK to wait for queuing.
Valkey input includes monitoring traffic.

For the main and six-second runs, the [harness and setup](../2026-12-21-distributed-storage/REPRODUCE.md) were
unchanged. Set `ARM=on` for both builds and run
`-test.run '^TestLocalStorageBench$/(^queue$|^queueCap$|^qos1$)'`.
The [42 batches](queue.jsonl) cover 332,520 operations. The
[neighbor measurements](neighbors.jsonl) use four alternating pairs on the
new build. For those trials other test suites had stopped. The throughput
comparison overlapped separate tests on the shared host.

The benchmark used three brokers and clients in one Linux arm64 Go process
with five CPUs, plus a loopback Valkey sidecar with one CPU and no disk
persistence. The figures exclude HAProxy, external client networks and
inter-pod latency. Short samples and host scheduling affect p99. Use
dedicated nodes for a production capacity decision.
