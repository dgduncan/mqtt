# Free-tier tenant guardrails on local Kubernetes

Tested the working tree of `codex/tenant-guardrails` based on MQTT
`v3.1.0` (4374e59) on 21 December 2026.

**Enforcement stopped the flood. The latency target remains open.** All
38,880 expected healthy deliveries arrived in order across three completed
comparisons. We observed no cross-tenant payloads or unexpected healthy
disconnects. Every enforcement phase stopped the source after 1,000 attempts
twice, with ten intervening reconnect refusals across members. At least one
healthy namespace exceeded the 10% p99 increase target in each run.

## Method

The [pressure test](../../cluster/tenant_pressure_test.go) ran three broker
instances in one Linux arm64 test process in a temporary Docker Desktop
Kubernetes pod. It used real cluster peer connections, in-process MQTT
client connections and a loopback Valkey 8 sidecar. The test container had
a five-CPU limit and 1,536 MiB of memory. This setup excludes HAProxy, TLS,
external client networks and inter-pod scheduling. Other development and
test work ran on the same machine.

Each healthy namespace used a publisher and a subscriber on different
members with the same client IDs and topic as the other namespaces. Each
publisher sent 480 uniquely identified QoS 0 messages at 40 per second
per phase. The timer covered the publish call through decoding the
subscriber's copy. Subscribers sent keepalive pings between phases. An
initial incomplete trial omitted those pings and timed out after the
broker's keepalive deadline. It is excluded from the comparisons.

The same nine pairs ran alone, then with an unlimited-rate QoS 0 source in
a tenth namespace under observation, then with that workload in a fresh
namespace under enforcement. The source sent 512-byte payloads in batches
of 16 and retried once per second on rotating members. It had no subscriber.
The existing acceptance limits were 50/s per client and 500/s per namespace.
The [example guard profile](../../hooks/tenant/README.md#optional-tenant-guardrails)
supplied the attempt, byte, connect and cooldown thresholds. Only the
flooder's policy mode changed. No monthly allowance was configured.

## Results

Attempt and accepted counts refer to the flooding source only. The p99
range spans the nine healthy subscribers. A miss is a latency increase of
at least 10% against the **same** subscriber's baseline in that run.

| Run | Phase | Attempts | Accepted | Forced closes | Healthy p99 range (µs) | Misses |
|---|---|---:|---:|---:|---:|---:|
| 1 | alone | 0 | 0 | 0 | 359.1–703.6 | — |
| 1 | observe | 5,536,384 | 650 | 0 | 170.3–263.5 | 0 of 9 |
| 1 | enforce | 2,000 | 100 | 2 | 307.1–645.4 | 2 of 9 |
| 2 | alone | 0 | 0 | 0 | 322.7–405.7 | — |
| 2 | observe | 5,388,704 | 650 | 0 | 220.5–328.5 | 0 of 9 |
| 2 | enforce | 2,000 | 100 | 2 | 393.4–762.2 | 8 of 9 |
| 3 | alone | 0 | 0 | 0 | 418.5–690.8 | — |
| 3 | observe | 4,771,888 | 651 | 0 | 1571.3–3522.8 | 9 of 9 |
| 3 | enforce | 2,000 | 100 | 2 | 353.7–594.4 | 1 of 9 |

Percentage change in p99 during enforcement by healthy namespace

| Run | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -5.6% | -5.4% | 17.0% | -36.6% | -21.2% | -24.3% | 48.6% | -20.9% | 6.8% |
| 2 | 42.6% | 91.5% | 108.9% | 41.6% | 73.9% | 44.3% | 13.8% | 16.9% | -3.0% |
| 3 | -10.0% | -21.3% | 16.7% | -30.5% | -48.8% | -39.3% | -7.0% | -6.8% | -26.0% |

The highest enforcement p99 was 0.762 ms. With 480 samples, the fifth
slowest delivery determines each p99. Short runs, a shared host and fixed
phase ordering limit conclusions about the source of the latency changes.
Repeat with longer samples, alternating phase order and separate broker
pods before treating the 10% target as met. The test asserts delivery
correctness and flood control, and reports latency as a separate criterion.

## Reproduction

Point the test at an isolated, disposable Valkey instance. The test uses
a new ledger prefix on each run. Without the address it uses an in-memory
test store.

```sh
MQTT_TEST_TENANT_VALKEY_ADDR=127.0.0.1:6379 \
MQTT_TEST_GUARD_PRESSURE=1 \
go test -count=3 -v -run '^TestTenantGuardPressure$' ./cluster
```
