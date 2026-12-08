# Cluster todo list

Open issues that affect how the cluster works.

- [ ] **Make rolling replacement safe when pod IPs change and peer discovery is disrupted.**
  - Restoring logging stalled a rollout: the surviving voter kept trying an old peer IP, while the replacement pods had empty Raft stores. See the restoration section of the [registry trace report](benchmark-results/2026-10-26-registry-trace/REPORT.md).
  - If the registry loses its leader, nothing can repair Raft membership: `reconcileRaft` (`cluster/registry.go`) acts only on the leader, and nothing uses Raft's `RecoverCluster` or a `ServerAddressProvider`. Without a quorum, every node disconnects its clients and refuses new connections until someone intervenes.
  - Require stable, caught-up voter membership before the rollout advances. The `/healthz` readiness gate combined with `OrderedReady` may already cover this; verify it with a rollout that changes pod IPs.
  - Provide an address-recovery path that works without an existing leader.

- [ ] **Handle a registry claim that commits but whose reply is lost.**
  - `propose` (`cluster/rpc.go`) retries on any RPC error and has no request ID, so a retry commits a second claim with a new epoch.
  - If the retry succeeds, admission skips the node's earlier claim (`takeoverFrom` in `cluster/sessions.go`), and the client connects normally.
  - If every retry times out, the client is refused, and the registry keeps a claim for a session the node does not hold. Nothing releases that claim until another node takes the session over. If the claiming node is unreachable at that point, the takeover waits out its lease before admitting the client.
  - Add claim cleanup, safe retries, and fencing for this case.
