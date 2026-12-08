# InflightQuotaDropped validation on Docker Desktop Kubernetes (2026-12-08)

Checks that the new `InflightQuotaDropped` counter (`SubscriberQuotaDropped` in `/stats`,
`mochi_cluster_subscriber_quota_dropped_total`, `$SYS/broker/messages/inflight/dropped/quota`)
counts exactly the qos 1 and 2 deliveries the broker drops on purpose when a subscriber's
inflight store is full.

## Environment

The same as [2026-10-26-saturation](../2026-10-26-saturation/summary.json), except the image:

- Docker Desktop Kubernetes, kind cluster type: one control plane and three workers, with Kindnet
  patched to `kindnetd:mochi-nfqueue-buffer`.
- Release `mochi-cluster` with three brokers. Its values were reused (`--reuse-values`):
  network policy enabled, allow-all auth, 50m CPU and 64Mi memory requested, 512Mi memory limit.
  Only `image.tag` was changed, to `quota-6c9d5280a11d`, built from the uncommitted working tree
  on top of `3da7659`.
- `MaximumInflight` is the default 8,192; `cmd/cluster` has no option to change it.
- The load generator was the `mochi-loadtest:saturation` pod from
  [loadgen.yaml](../2026-10-26-saturation/loadgen.yaml), with publishers and subscribers spread
  over all three brokers.
- [run.py](run.py) is a copy of the saturation runner. It also records the
  `SubscriberQuotaDropped`, `$SYS` quota, `Forwarded`, and `Received` deltas.

## Overload replay: no slow subscriber

All rows are in [results.jsonl](results.jsonl).

| Trial | Expected deliveries | Missing | Quota drops |
| --- | ---: | ---: | ---: |
| baseline-qos2 | 4,000 | 0 | 0 |
| qos2-6sub-target-120000 (lost 570 on 2026-10-26) | 4,320,000 | 0 | 0 |
| qos1-6sub-target-120000 | 4,320,000 | 0 | 0 |
| qos2-6sub-target-240000 (about 67k publishes/s achieved) | 4,320,000 | 0 | 0 |
| qos1-6sub-unlimited-window1024 (about 92k publishes/s) | 3,600,000 | 0 | 0 |

The October loss did not reproduce. The loadtest subscribers acknowledge immediately, so none
of them got 8,192 messages behind, and the counter correctly stayed at 0.

## Slow subscriber: exact reconciliation

[slow_trial.sh](slow_trial.sh) runs each trial while [slow_subscriber.py](slow_subscriber.py)
is connected to `mochi-cluster-1`. The slow subscriber is an MQTT v5 client with Receive
Maximum 65535, subscribed to `loadtest/#` at qos 1. It reads every message but never
acknowledges one. Most of its deliveries are forwarded from the other two brokers. Expected
drops are the published messages minus the messages the slow subscriber received. All rows are
in [reconciliation.jsonl](reconciliation.jsonl).

| Trial | Published | Slow subscriber received | Expected drops | `SubscriberQuotaDropped` | `$SYS` quota | Normal subscribers missing |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| slow-qos1 (6 pubs × 20k, 10k/s each) | 120,000 | 8,192 | 111,808 | 111,808 | 111,808 | 0 of 720,000 |
| slow-qos2 (6 pubs × 20k, 10k/s each) | 120,000 | 8,192 | 111,808 | 111,808 | 111,808 | 0 of 720,000 |
| slow-qos1-unlimited (6 pubs × 100k, window 1024) | 600,000 | 8,192 | 591,808 | 591,808 | 591,808 | 0 of 3,600,000 |

- The counter matched the expected drops exactly in every trial, in both `/stats` and `$SYS`.
- All drops were counted on `mochi-cluster-1`, the slow subscriber's node. The other nodes
  recorded none.
- `SubscriberMessagesDropped` and cluster forwarding drops were 0.
- `SubscriberInflightDropped` equalled the quota count.
- The six normal subscribers received every message, with no duplicates, so the drop policy
  confined the loss to the slow client.
- No pod restarted.

## Not covered

- A small `MaximumInflight` on Kubernetes. `cmd/cluster` cannot set it; the local single-node
  check with a limit of 64 also matched exactly.
- Losses from causes other than the quota, such as link failures during a partition. The chaos
  suite covers those paths.

## Cluster state after the run

- The release is still on `quota-6c9d5280a11d`; it was on `auth-fix` before.
  `helm rollback mochi-cluster 9` restores the previous revision.
- The `mochi-loadtest` pod was deleted.
