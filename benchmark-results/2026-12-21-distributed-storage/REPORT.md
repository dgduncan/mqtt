# Distributed storage limits on local Kubernetes

21 December 2026 · MQTT `codex/distributed-storage-limits` · base `c77bb4d`

**Keep atomic storage limits. Prioritize reducing the cost of a full offline
queue before scaling a shared free-tier cell.** All three caps held in every
trial. With the new limits enabled, ten tenants sustained 400 retained QoS 1
deliveries/s with a median run p99 of 0.698 ms and no lost deliveries. The
largest risk was a tenant continuing to publish to a full queue within
the allowed rate.

## Impact on nine other tenants

**Healthy delivery p99 rose from 0.817 ms to 3.363 ms (4.1×).** All nine
healthy tenants exceeded the 10% increase target in every pair. All deliveries
took less than 25 ms, even including time waiting to start a scheduled send.

| Median across four pairs | Full queue idle | 75 attempts/s to full queue |
|---|---:|---:|
| Healthy p50 | 0.363 ms | 0.299 ms |
| Healthy p95 | 0.575 ms | 2.747 ms |
| Healthy p99 including scheduling delay | 1.728 ms | 3.654 ms |
| Total Valkey input | 1.70 MB/s | 284.44 MB/s |
| Valkey CPU, share of one core | 5.7% | 26.5% |
| Go process allocation rate | 16.95 MB/s | 1,913.44 MB/s |

Both phases kept the tenth tenant's queue full. During the busy phase three
publishers in that tenant sent 25 messages/s each with 64 KiB payloads, one
per broker. Each targeted a different offline session. All nine other
tenants continued sending retained QoS 1 at 40/s each. All tenants used the
same guard and allowance settings as the paced test. The test alternated
which phase came first, with six seconds per phase and 2,160 healthy
deliveries per phase. All 17,280 healthy deliveries arrived in order. All
1,800 additional queued copies were refused without changing the charge.

| Pair | First phase | Idle p99 | Busy p99 | Change | Tenants above 10% increase |
|---|---|---:|---:|---:|---:|
| 1 | Idle | 0.907 ms | 3.509 ms | +286.8% | 9/9 |
| 2 | Busy | 0.787 ms | 3.412 ms | +333.6% | 9/9 |
| 3 | Idle | 0.848 ms | 3.315 ms | +291.0% | 9/9 |
| 4 | Busy | 0.750 ms | 3.259 ms | +334.3% | 9/9 |

The 10% column uses the [prior tenant latency target](../2026-12-21-tenant-guardrails/REPORT.md)
and compares each healthy tenant with itself. This workload exercises
storage contention with an in-policy publisher. It differs from the earlier
unlimited QoS 0 flood.

## Throughput and latency

The nine main passes timed 3,050,460 operations, including 2,278,800 verified
live deliveries and the deliberate quota refusals. Base is the parent commit.
Off and on are the working tree with the storage limits disabled and enabled.

| Workload | Base/s | Off/s | On/s | On vs base | On vs off |
|---|---:|---:|---:|---:|---:|
| Paced retained QoS 1 | 400 | 400 | 400 | — | — |
| Live QoS 0 | 190,921 | 185,699 | 170,292 | -10.8% | -8.3% |
| Live QoS 1 | 26,556 | 25,934 | 32,580 | +22.7% | +25.6% |
| Retained QoS 0 overwrite | 78,447 | 73,637 | 72,538 | -7.5% | -1.5% |
| Offline entries 1–64 | 13,876 | 10,978 | 15,424 | +11.2% | +40.5% |
| Offline entries 65–256 | 4,674 | 4,217 | 6,586 | +40.9% | +56.2% |
| Offline entries 257–512 | 2,120 | 1,988 | 2,967 | +40.0% | +49.3% |
| Offline 64 KiB, entries 1–40 | 477 | 508 | 507 | +6.2% | -0.2% |

| Latency in ms | Base p99 | Off p99 | On p50 | On p95 | On p99 | On p99 range |
|---|---:|---:|---:|---:|---:|---:|
| Paced retained QoS 1 | 0.807 | 0.820 | 0.325 | 0.518 | 0.698 | 0.632–1.025 |
| Live QoS 0 | 0.281 | 0.283 | 0.043 | 0.113 | 0.309 | 0.285–0.316 |
| Live QoS 1 | 0.680 | 0.715 | 0.177 | 0.335 | 0.522 | 0.497–0.524 |
| Retained QoS 0 overwrite | 0.399 | 0.442 | 0.131 | 0.216 | 0.369 | 0.344–0.389 |
| Offline entries 1–64 | 1.446 | 2.176 | 0.577 | 1.224 | 1.803 | 1.304–2.024 |
| Offline entries 65–256 | 4.739 | 5.078 | 1.362 | 2.815 | 3.676 | 3.616–3.772 |
| Offline entries 257–512 | 9.310 | 9.740 | 3.159 | 5.323 | 6.689 | 6.414–7.420 |
| Offline 64 KiB, entries 1–40 | 15.097 | 14.929 | 5.336 | 11.907 | 13.861 | 13.398–18.526 |

- **QoS 1** improved in all three rounds. In the enabled path the broker
  [skips persisting the publisher's transient PUBACK](../../server.go#L1087).
  For live QoS 1 this reduced Valkey input from 3,218 to 2,136 bytes per
  delivery. The benchmark measures the combined change, including this saving.
- **Retained overwrites** ran 7.5% slower than the parent and 1.5% slower
  than the same binary with limits off. The
  [replicas check versions](../../cluster/retained.go#L190) in Valkey
  instead of rewriting the retained record. Valkey input fell by 36%.
- **QoS 0** varied. The initial 8.3% difference between on and off shrank
  to 0.6% in [four extra same-binary pairs](qos0.jsonl) run in alternating
  order, at 205,053/s on and 206,250/s off. Across all seven pairs the
  median paired rate change was −3.7%, with a range from −12.2% to +5.2%.
  Every 200,000-message interval recorded just 14 bytes of Valkey input
  from monitoring. The size of a QoS 0 penalty remains uncertain.
- **Short offline bursts** were variable. One limits-off trial had an
  11 ms p99 at depths 1–64. At depths 257–512 the enabled path was faster
  in every round, yet still sent about 355 KB per 512-byte append.

## What happened at each limit

Each row gives the result of one trial. Three trials per limit produced
identical counts and final usage. The two byte tests used 64 KiB payloads.
The remaining room was smaller than the charge for another record.

| Shared ceiling | Attempts | Stored | Refused | Final usage | Overshoot |
|---|---:|---:|---:|---:|---:|
| 1,000 retained topics | 1,200 | 1,000 | 200 | 1,000 topics | 0 |
| 10 MiB retained | 120 | 79 | 41 | 10,464,656 B | 0 B |
| 16 MiB queued | 300 | 126 | 174 | 16,687,188 B | 0 B |

A retained refusal leaves the live publish available. A queue refusal
discards the new subscriber copy. The final 120 attempts of each queue
test were all refused. Those attempts ran at a median 347/s with a 15.24 ms
p99 for the publisher to observe completion. This is refusal throughput.

## Why full queues matter

The [session checkpoint](../../cluster/state_store.go#L175) collects the
existing inflight entries, adds the proposed message and computes the
charge. The [store client](../../cluster/storage_limits.go#L120) serializes
that candidate session and sends it to Valkey before the atomic script can
refuse it. The parent already rewrote the session on successful appends.
The new limit bounds stored bytes while attempted writes can still consume
substantial CPU, memory bandwidth and network capacity.

| Workload | Input B/op, base | Input B/op, on | Valkey CPU µs/op, on | Go allocations KiB/op, on |
|---|---:|---:|---:|---:|
| Paced retained QoS 1 | 10,235 | 4,704 | 143.2 | 44.5 |
| Live QoS 0 | 0 | 0 | 0.0 | 11.0 |
| Live QoS 1 | 3,218 | 2,136 | 22.2 | 24.0 |
| Retained QoS 0 overwrite | 3,841 | 2,448 | 13.3 | 15.9 |
| Offline entries 1–64 | 31,687 | 30,567 | 55.5 | 172.0 |
| Offline entries 65–256 | 149,641 | 148,521 | 126.1 | 791.8 |
| Offline entries 257–512 | 356,166 | 355,046 | 286.0 | 1,919.9 |
| Offline 64 KiB, entries 1–40 | 1,798,097 | 1,796,975 | 1,860.9 | 6,841.9 |
| Offline 64 KiB, full queue | — | 3,768,560 | 2,793.4 | 13,853.8 |

Valkey input includes the encoded record and protocol overhead. Go allocation
is cumulative churn, including the in-process test clients. The last row measures
only refusals. It averaged 3.77 MB sent to Valkey per 64 KiB attempt, about
58 times the payload, with no growth in the queue.

**Recommended next change.** Store queued messages individually and update
the per-session and tenant totals atomically with each insert or removal.
Keep the ownership epoch and idempotent retry checks. That would let a
refused enqueue send just the proposed record. Repeat the neighbor test
and the existing migration, expiry and restart suite before rollout.

## How to interpret the numbers

Base is MQTT `c77bb4d`. Off and on use the same build of the local
`codex/distributed-storage-limits` working tree, changing only namespace storage
configuration. All three store shared session and retained state in Valkey. Each configuration ran once in each position across three rounds.
The tables show medians of run-level results. The p99 range gives the minimum
and maximum of the enabled runs. Threshold tests run only with limits enabled.

- **Paced traffic** used ten tenants, one publisher and one subscriber per
  tenant, on different brokers. Clients reused IDs and topics across tenants.
  Each publisher sent 40 retained QoS 1 messages/s for eight measured seconds
  with 512-byte payloads after 12 warm-up messages. This exercised the tenant
  hook, a synced 1 GB allowance, guard enforcement, and rate limits of 50/s per
  client and 500/s per tenant. The rate column is capped by design.
- **Maximum throughput** used ten concurrent publishers in ten tenants and
  one operation at a time per publisher. Publish rate controls and monthly
  allowances were off. Live QoS 0, live QoS 1 and retained overwrites measured
  200,000, 50,000 and 80,000 messages per run, respectively, after warm-up.
  Subscriber payloads carried tenant and sequence IDs and were checked in
  order. Live latency ran from the publisher write through subscriber decode.
  For QoS 1, throughput includes the subscriber acknowledgement and a ping
  confirming that the broker processed it.
- **Storage timing** used the publisher's PINGRESP after each publish to
  include local processing. PUBACK alone can precede queuing. Retained-only
  writes used QoS 0. Offline tests used persistent QoS 1 subscribers on
  their publisher's broker. The depth ranges refer to each of ten sessions
  growing from empty. Threshold and 64 KiB tests used a single tenant with
  one publisher per broker and, for queues, one offline session per broker.
  Final retained convergence, stored counts, drops and readiness were checked
  outside the timer. Quota bytes are the broker's accounting estimate.
- **Environment** used a disposable Docker Desktop Kubernetes pod on Linux
  arm64. Three broker instances and in-process MQTT clients shared one Go
  process with a five-CPU limit and 1,536 MiB. Peer traffic used real loopback
  sockets. A Valkey 8.1.13 sidecar had one CPU and 1 GiB, with disk persistence
  disabled. HAProxy, TLS, inter-pod network latency and disk durability are
  outside these results. Short trials on a shared machine make small rate
  differences hard to interpret. These numbers cannot size a production cell.

One discarded pilot timed out on a 64 KiB packet because the synchronous
test pipe could block writing the next ping while the broker was writing
PUBACK. The measured client reads PUBACK first. All groups reran from scratch
with identical corrected client code.

[Reproduction guide](REPRODUCE.md) · [Benchmark data](results.jsonl) · [Neighbor data](neighbors.jsonl)
