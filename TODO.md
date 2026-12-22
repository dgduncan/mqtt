# Cluster todo list

Open issues that affect how the cluster works.

## Tenant guardrails

Keep policy configurable through [the tenant hook](hooks/tenant/README.md).
The embedding application supplies plan thresholds and customer messaging.

### P0 — Publish admission and reconnects

- [x] Count the full MQTT fixed header in `Client.ReadFixedHeader`, including
      the encoded Remaining Length. Test exact limits and one byte over at
      each length width, including the 262,144-byte limit.
- [x] Measure attempted PUBLISH counts and encoded bytes per client and
      namespace, including refusals. Check size and load as early as possible
      before allocating the body. Keep accepted ingress and successful
      delivery counters separate for accounting.
- [x] Extend [namespace admission](namespace_hook.go) with an optional
      decision carrying allow, reject or disconnect, reason and retry delay.
      Preserve existing hooks and MQTT 3.1.1 and 5 refusal behaviour. Support
      observation mode that records the proposed action without applying it.
- [x] Use local token buckets for bursts and sustained load. Keep per-packet
      decisions free of network calls. Distinguish client abuse from tenant
      budget exhaustion and allowance holds so a shared limit cannot cause
      every device to accrue strikes.
- [x] Share escalating cooldowns through Valkey across member changes. Key
      them by namespace generation, authenticated principal and client ID.
      Bound state, expire old strikes and test concurrent reconnects, member
      restarts, store outages and isolation between identical client IDs.
- [x] Evict idle connections independently of keepalive pings. Exercise
      a live subscriber, a stalled subscriber and an idle device together.
- [x] Enforce [retained count, retained bytes and queued QoS bytes](hooks/tenant/README.md#distributed-storage-limits)
      across members. [Storage tests](cluster/storage_limits_test.go) cover
      competing writes, replacements, migration, recovery, stale replicas,
      store outages and capacity release on deletion, acknowledgement or expiry.
- [x] Persist [capped QoS queues incrementally](cluster/MULTITENANCY.md#incremental-offline-queues).
      [Regression tests](cluster/queue_store_test.go) cover bounded write size,
      retries, replay order, ownership changes and upgrade from embedded queues.

### P1 — Connection and delivery pressure

- [x] Expose connection attempt and authentication outcome events for host
      policy. Check cooldowns after authentication and before taking over
      an existing session. Test shared credentials and fleet reconnects.
- [x] Budget final subscriber bytes across members, including fan-out,
      replay and retries. Bound slow subscribers and subscription churn.
      Test mixed QoS, cross-member delivery and bounded queues.
- [x] Export bounded metrics for attempted, accepted and refused traffic,
      disconnects and cooldowns by reason. Provide per-device events to the
      host without high-cardinality metric labels or per-packet logging.
- [x] Run the [three-member pressure comparison](benchmark-results/2026-12-21-tenant-guardrails/REPORT.md)
      with nine healthy namespaces and one flooding namespace. Verify zero
      cross-tenant deliveries, unexpected healthy disconnects or message loss.
- [ ] Keep the p99 delivery latency increase below 10% for every healthy
      namespace. Repeat on dedicated nodes with longer samples and alternating
      phase order to distinguish host variance from broker contention.
      In [the two longer full-queue comparisons](benchmark-results/2026-12-21-incremental-queues/REPORT.md#longer-latency-check),
      one of 18 per-tenant comparisons exceeded the target.

### P2 — Adaptive limits

- [ ] Evaluate host-provided pressure signals for adaptive throttling after
      validating fixed budgets and recovery under sustained load.

## Cluster membership and session recovery

- [x] **Make rolling replacement safe when pod IPs change and peer discovery is disrupted.** Fixed 2026-12-08.
  - Raft now resolves each voter's address from gossip by node name (`raftAddresses` in `cluster/registry.go`), falling back to the configured address. A survivor without a leader reaches replaced nodes at their new IPs, wins an election with their votes, and then records the new addresses. This is what the manual DNAT rule did in the [registry trace report](benchmark-results/2026-10-26-registry-trace/REPORT.md).
  - memberlist's `DeadNodeReclaimTime` now defaults to 5 seconds, so a replacement with the same name and a new IP is accepted soon after its predecessor is declared dead. Before, it was refused as a conflicting address until the dead node was forgotten.
  - `TestRaftRecoversWhenVotersReturnAtNewAddresses` replaces two of three voters at new addresses with empty stores. It recovers in about 10 seconds; without the fix it stays leaderless.
  - A node out of contact with the registry now joins its seeds again every 2 seconds (`rejoinLoop` in `cluster/cluster.go`). Replacements that start before the survivor has declared their predecessors dead are refused as conflicting addresses; without the rejoin, the survivor only accepted them at the next 30-second gossip exchange. `TestReplacementsRejoinAfterEarlyConflict` covers this and fails without the rejoin.
  - On Docker Desktop Kubernetes, a normal rollout changed every pod IP and finished in 14 seconds. Force-deleting the leader and a follower at once brought all three pods back ready within 7 seconds, with new IPs. The survivor became leader with its registry intact (index 314 before, 319 after, no rebootstrap). Afterwards, 3,000 connects and 720,000 QoS 1 and 720,000 QoS 2 cross-node deliveries all succeeded.
  - Retested 2026-12-09. Before the rejoin, one force-delete hit the early conflict and took 62 seconds, with all three pods unready for about 46 seconds. With it, three trials recovered in 15, 15 and 9 seconds (the first two hit the conflict), with no rebootstrap. Rollouts took 15 to 16 seconds with every IP changed. Afterwards, 3,000 connects and 720,000 QoS 1 and 720,000 QoS 2 cross-node deliveries all succeeded.
  - [ ] Remaining risk: with in-memory Raft stores, replacing a majority of voters at once can lose registry entries that only the replaced nodes had. Persistent Raft stores (`RaftLogStore`, `RaftStableStore`, `RaftSnapshotStore`) avoid this.

- [x] **Handle a registry claim that commits but whose reply is lost.** Fixed 2026-12-08.
  - A committed claim makes the session's current holder give the session up. If the claimant then refused the client, the session (subscriptions and queued messages) was dropped. Now, after a failed attempt, `claim` and `claimIf` check this node's copy of the registry for their own committed claim (`proposeOnce` and `claimCommitted` in `cluster/rpc.go`). If it is there, they carry on with it instead of claiming again or refusing the client. A claim with no reply within a tenth of `ClaimTimeout` (500ms by default) also starts watching for its own commit while it waits (`callWatching`), because the previous holder drops the session `ClaimTimeout` after it sees the claim. The Raft command format is unchanged, so mixed-version rollouts are unaffected.
  - `TestSessionKeptWhenClaimReplyLost` loses the reply to a committed claim: the client is admitted with its session and queued message, and the claim is sent only once. Without the fix, the client is refused. It also checks the client is admitted well within the holder's grace period.
  - On Docker Desktop Kubernetes (2026-12-09), the claimant's node dropped every data packet from the leader's forward port, so the claim committed but its reply was lost. With the first version of the fix, the client was admitted only after the full 5-second `ClaimTimeout`, just ahead of the holder dropping the session. With `callWatching`, it was admitted after 0.52 seconds with its session and all 20 queued messages.
  - [ ] Remaining risk: if the claimant can't see its claim before the holder's grace period ends, for example because it is also cut off from Raft replication, the holder drops the session. If it still can't see it 500ms after its request times out (`claimRecoveryWait`), it refuses the client.
