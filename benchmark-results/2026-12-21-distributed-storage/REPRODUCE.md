# Reproducing the local storage benchmark

The two test sources use the broker's existing cluster test helpers. Keep the
`.txt` suffix in this directory so these benchmarks stay out of normal test
runs. Use disposable source trees. The test writes fresh keys to Valkey
without removing them and measures instance-wide counters. Use a dedicated
Valkey only.

## Build

Run from the MQTT repo with the measured implementation checked out. The
commands below include uncommitted Go sources and use the original baseline.
The benchmark used Go 1.27.2 with the race detector disabled for both builds.
The cluster architecture was Linux ARM64. The test used the uncommitted
guardrail implementation in the fork as of 21 December 2026.

```sh
set -e
here="$PWD/benchmark-results/2026-12-21-distributed-storage"
scratch=$(mktemp -d)
mkdir "$scratch/base" "$scratch/work"
git archive c77bb4d -- go.mod go.sum '*.go' | tar -xf - -C "$scratch/base"
git ls-files -co --exclude-standard -z -- go.mod go.sum '*.go' |
  tar -cf - --null -T - | tar -xf - -C "$scratch/work"
cd "$scratch"
for tree in base work; do
  cp "$here/local_storage_bench_test.go.txt" "$tree/cluster/local_storage_bench_test.go"
  (cd "$tree" && GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
    go test -mod=readonly -c -o "../$tree.test" ./cluster)
done
cp "$here/local_neighbors_test.go.txt" work/cluster/local_neighbors_test.go
(cd work && GOWORK=off CGO_ENABLED=0 GOOS=linux GOARCH=arm64 \
  go test -mod=readonly -c -o ../neighbors.test ./cluster)
```

## Run

The [pod specification](pod.yaml) binds the store to loopback with no service.
The cluster must be local and have enough capacity for the two containers.
The test runner uses three in-process brokers. The `ARM` environment variable
selects the comparison group. A fresh namespace avoids sharing data with
other local workloads.

```sh
ns=mqtt-bench-$(date +%s)
kubectl --context docker-desktop create namespace "$ns"
benchkubectl() {
  kubectl --context docker-desktop -n "$ns" "$@"
}
benchkubectl create -f "$here/pod.yaml"
benchkubectl wait --for=condition=Ready pod/perf --timeout=90s
benchkubectl exec perf -c store -- valkey-cli PING
for name in base work neighbors; do
  benchkubectl exec -i perf -c runner -- sh -c \
    "cat >/tmp/$name.test && chmod 700 /tmp/$name.test" <"$name.test"
done

for pass in 1-on 1-base 1-off 2-off 2-on 2-base 3-base 3-off 3-on; do
  arm=${pass#*-}
  tree=work
  if [ "$arm" = base ]; then tree=base; fi
  benchkubectl exec perf -c runner -- env ARM="$arm" ROUND="${pass%-*}" \
    "/tmp/$tree.test" -test.timeout 4m -test.v -test.run '^TestLocalStorageBench$' >"$pass.log"
done
for round in 1 2 3 4; do
  benchkubectl exec perf -c runner -- env ARM=on ROUND="$round" \
    /tmp/neighbors.test -test.timeout 60s -test.v -test.run '^TestLocalStorageNeighbors$' \
    >"neighbors-$round.log"
done
benchkubectl exec perf -c runner -- sh -ec '
for pass in 4-off 4-on 5-on 5-off 6-on 6-off 7-off 7-on; do
  env ARM="${pass#*-}" ROUND="${pass%-*}" /tmp/work.test \
    -test.timeout 40s -test.v -test.run "^TestLocalStorageBench$/^qos0$"
done' >repeat.log
grep '^RESULT ' repeat.log | cut -d ' ' -f 2- >qos0.jsonl
grep -h '^RESULT ' [123]-*.log | cut -d ' ' -f 2- >results.jsonl
grep -h '^NEIGHBORS ' neighbors-*.log | cut -d ' ' -f 2- >neighbors.jsonl
kubectl --context docker-desktop delete namespace "$ns"
```

The harness prints one line per measured batch. Confirm all tests passed.
If a command stops early, delete the temporary namespace once finished
inspecting the failure. Logs and compiled tests are in `$scratch`.

## Incremental queue comparison

Use two builds with distributed storage limits, one before the queue change
and one after. Set `ARM=on` for both and select
`-test.run '^TestLocalStorageBench$/(^queue$|^queueCap$|^qos1$)'`.
For the longer neighbor trials, set `samples = 1000` and `burst = 625` in the
scratch copy of [the neighbor test](local_neighbors_test.go.txt). Call
`Sync(ctx)` on all healthy and pressure hooks before timing each phase to
refresh the usage leases.

## Reading the data

- Group [results.jsonl](results.jsonl) by `test`, `end` and `arm`. The report
  uses the median of three rates and the median of each run's percentile.
  The percentage changes divide those medians. Time units are microseconds
  except for `seconds` and `valkey_cpu_s`.
- `end` counts attempts per publisher including warm-up and earlier batches.
  `samples` counts all timed attempts across workers in this batch.
  `total_rejected` and `total_dropped` accumulate from the beginning of the
  workload. A denied queued copy increments both counts. `topics`, `retained`
  and `queued` sum the shared counters across test namespaces. Base and off
  leave these fields at zero because the counters are disabled.
- `valkey_input`, `valkey_output` and `valkey_cpu_s` are deltas from Valkey INFO
  around the timed interval, including monitoring and background traffic.
  Peer replication can finish after this interval. `alloc` sums bytes
  allocated by the Go process including clients. `gc` counts collections.
- [qos0.jsonl](qos0.jsonl) contains the separate four pairs for QoS 0,
  including 1,600,000 additional checked deliveries. Pair within each round.
- [neighbors.jsonl](neighbors.jsonl) contains matched quiet and busy phases
  for each round. `scheduled_p99_us` includes delay from the target send time
  through subscriber receipt. `tenant_p99_us` follows the same nine tenants
  across each pair. The busy phase comes first in even rounds.
