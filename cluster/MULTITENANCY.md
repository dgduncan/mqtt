# Native multi-tenancy

Run one MQTT server and one cluster member per pod. Give each customer one
stable namespace ID and a positive generation. A customer can connect to
any ready member. Two customers can use the same MQTT client ID, topic,
packet ID and shared subscription group at the same time.

The broker authenticates CONNECT before a session claim or takeover. It
selects the namespace's indexes before matching MQTT filters. MQTT topics,
identifiers and payloads stay unchanged. A separate Raft ownership epoch
orders takeovers within each namespace.

## Choosing the deployment mode

| Mode | State that survives |
| --- | --- |
| [Standalone example](../examples/namespaces/main.go) | In-memory state while the process is alive |
| Shared cluster with memory stores | Live takeover and planned session migration between available members |
| Persistent Raft voters | Namespace generations, suspension, limits, ownership and ownership history across restarts |
| Persistent voters and shared Valkey | Also restores checkpointed persistent sessions, subscriptions, inflight messages, pending delayed wills and retained records |

Use a **new homogeneous group**. Legacy members, unscoped logs and legacy
storage hooks are incompatible with this mode. Give the group dedicated
credentials, a unique storage prefix and fresh voter directories. Existing
single-tenant brokers keep their original behavior when no namespace
authenticator is configured. There is no automatic import of legacy data.

## Configuring the cluster executable

Set `MQTT_NAMESPACE_FILE` to a private JSON file on each member. This example
uses placeholders. Supply actual random credentials through your secret
manager. Both example users may read and write the same public topics.

```json
{
  "tenants": [
    {
      "id": "tenant.alpha", "generation": 7,
      "max_clients": 100, "max_sessions": 200,
      "users": [
        {"username": "alpha", "password": "<alpha-secret>", "read": ["#"], "write": ["#"]}
      ]
    },
    {
      "id": "tenant.beta", "generation": 7,
      "max_clients": 100, "max_sessions": 200,
      "users": [
        {"username": "beta", "password": "<beta-secret>", "read": ["#"], "write": ["#"]}
      ]
    }
  ]
}
```

- Usernames are unique across this credential file. A successful credential
  lookup binds the namespace and principal. Neither a hostname nor a topic
  supplied by the client selects a namespace.
- Missing ACL grants deny access. Use ordinary MQTT filters in grants. A
  shared subscription is checked against its inner filter. Wildcards at
  the first level exclude dollar-prefixed topics. Writes include the will
  topic. Reads cover requested filters and individual deliveries.
- Within one namespace an MQTT client ID owns its session. Set `client_id`
  on each user to constrain which ID it may claim when principals have
  different privileges. Unrestricted principals in the same namespace can
  resume each other's sessions if they know the ID.
- `max_clients` counts online IDs. `max_sessions` includes offline sessions.
  Zero disables that limit. Raft evaluates these limits across the entire
  group. The process-wide connection ceiling still applies on each pod.
- The optional `storage` object sets shared storage quotas. Install a
  compatible binary on every voter and configure the same persistent
  Valkey state store before registering a capped generation. Existing
  registrations without storage quotas keep their original encoding.
- Load identical files on all members. The CLI reads the file at startup.
  Roll the members to pick up changes. The group replicates lifecycle and
  limits. Operators distribute authentication and ACL policy separately.

| Setting | Purpose |
| --- | --- |
| `MQTT_NODE_NAME`, `MQTT_ADVERTISE`, `MQTT_SEEDS` | Stable unique voter name, reachable pod IP and gossip addresses |
| `MQTT_BOOTSTRAP` | Only one initial voter may bootstrap. The chart uses `auto` for ordinal zero |
| `MQTT_GOSSIP_KEY` | Shared base64-encoded gossip key of 16, 24 or 32 decoded bytes |
| `MQTT_PEER_TLS_DIR` | Dedicated group CA in `ca.crt`, certificate in `tls.crt` and key in `tls.key`. Certificates need DNS SAN `mqtt-peer` and client and server usage |
| `MQTT_DATA_DIR` | Private writable directory per voter for Bolt logs, stable state and snapshots |
| `MQTT_VALKEY_URL`, `MQTT_STATE_PREFIX` | Shared Redis-compatible endpoint and unique group prefix. Requires persistent Raft storage |
| `MQTT_TENANT_POLICY_FILE`, `MQTT_TENANT_MEMBERS` | Optional non-secret JSON policy file and fixed number of member slots. Equivalent to `-tenant-policy-file` and `-tenant-members` |
| `MQTT_TENANT_LEDGER_URL` | Optional separate Redis-compatible endpoint for usage and cooldowns. Defaults to the state store and uses the same group prefix |

Peer TLS protects RPC, replication and Raft. Use a dedicated trust root for
each group. Peers trusted by that CA can act on behalf of the group. Protect
the MQTT client connection separately with TLS at the edge or broker.
Keep the admin listener private. Do not combine namespace mode with
`MQTT_ALLOW_ALL` or `MQTT_AUTH_FILE`.

## Kubernetes

Build and publish an image from this branch to your own registry before
deploying. Reference the built image explicitly. The chart also needs
Secrets in the release namespace.

```yaml
replicaCount: 3
image:
  repository: registry.example.com/mqtt
  tag: my-tested-build
namespaces:
  existingSecret: broker-tenants       # tenants.json
  peerTLSSecret: broker-peer-tls       # ca.crt, tls.crt, tls.key
  valkeySecret: broker-valkey          # url
  statePrefix: free-cell-eu-1
cluster:
  gossipKey:
    existingSecret: broker-gossip      # gossip-key
persistence:
  enabled: true
  size: 2Gi
service:
  type: ClusterIP
```

```sh
helm lint deploy/helm/mochi-cluster -f values-private.yaml
helm template free deploy/helm/mochi-cluster -f values-private.yaml | kubectl apply --dry-run=server -f -
```

The example assumes TLS termination upstream of the private service.
Permit client traffic only from the intended edge. Use separate writable
volumes for the voter IDs. The chart starts persistent voters in parallel
so a cold group can regain quorum. Preserve the PVCs and the matching
Valkey dataset across restarts. Loss of all voter state requires an
explicit recovery plan. A Valkey hash alone cannot establish ownership.

## Tenant policy

The [free-tier profile](../deploy/helm/mochi-cluster/examples/free-tier.yaml)
installs the [tenant hook](../hooks/tenant/README.md) on every namespace.
Start with a new group and the four Secrets listed in the profile. Choose a
stable, unique state prefix and a broker image built with the matching chart.

```sh
chart=deploy/helm/mochi-cluster
helm template free "$chart" -f "$chart/examples/free-tier.yaml" \
  --set-string image.repository="$IMAGE" --set-string image.tag="$TAG" \
  --set-string namespaces.statePrefix="$GROUP"
```

Set `tenantPolicy.enabled` to enable the hook. With it disabled, the
broker continues to use just the native namespace limits and ACLs. The
chart mounts the non-secret policy in a ConfigMap and passes the file
path and replica count as flags. Older binaries reject the flags.
For a direct launch, use the JSON representation of `tenantPolicy`
without `enabled` or `ledgerSecret`. Unknown fields and invalid policies
stop startup. Use one identical policy for the group.

| Section | Enforcement |
| --- | --- |
| `limits.maxClients`, `maxSessions`, `maxRetainedMessages`, `maxRetainedBytes`, `maxQueuedBytes` | Each namespace gets its own group-wide ceilings. The smaller positive value from the policy and the namespace Secret wins. Storage caps require persistent voters and shared Valkey state. |
| `limits.maxPacketBytes`, `receiveMaximum`, `maxInflight`, `maxSessionExpiry`, `topicAliasMaximum`, `noInheritedPropertiesOnAck` | MQTT capabilities shared by all clients. Session expiry is in seconds. Explicitly set the topic alias maximum to zero to disable aliases. |
| `limits.maxSubscriptions`, `publishRatePerSecond`, `tenantPublishRatePerSecond` | Caps filters per session and accepted publishes per client and namespace, independently of guardrail mode. |
| `guardrails` | Set `mode` to `observe` to record proposed actions or `enforce` to apply them. Leave the section at its default to turn off guardrails. The [values reference](../deploy/helm/mochi-cluster/values.yaml) lists attempt, byte, reconnect, subscription churn, delivery, idle, write and cooldown settings. Use duration strings such as `500ms` and `10m`. |
| `usage` | A shared ledger tracks accepted traffic, delivery and connection time. Omit `monthlyBytesOut` for unlimited egress. An explicit zero holds all new client publishes. |

Each voter uses the final ordinal of its node name, for example slot 2
for `free-mochi-cluster-2`. Tenant rates and bursts are split across fixed
slots. Client buckets are local. Keep ordinals unique, keep membership
fixed during rollouts and avoid autoscaling this profile. Changing the
policy triggers a rolling restart. Changing credentials in an existing
Secret requires a separate rollout. During a rollout old and new hook
settings can coexist. Raft fixes connection, session and storage ceilings
at registration. Changing those ceilings requires a new generation or a
new group. A mismatched member cannot serve that namespace.

By default the ledger reuses the Valkey state pool with separate keys.
For a dedicated ledger set `tenantPolicy.ledgerSecret` to a Secret holding
`url` and supply `namespaces.statePrefix`. A ledger alone supports usage
and progressive cooldowns. It provides no durable MQTT session storage.
Set a positive `guardrails.eventBuffer` to log device decisions at info
level. Restrict access to those logs because they include client IDs.

The example grants each namespace generation 1,000,000,000 delivered
bytes each UTC calendar month. The broker reads existing totals before
serving, syncs every `syncInterval`, handles early flush requests and
flushes on shutdown. `syncTimeout` bounds each checkpoint. A capped hook
holds new publishes when totals are stale beyond `maxSyncAge`, at rollover
until the new month is synced, or when the cap is reached. Pending
deliveries, retries and concurrent traffic can exceed this soft ceiling.
Account-wide suspension, carryover of spending across generations and
durable billing reports remain the application's responsibility.
See [reporting and allowances](../hooks/tenant/README.md#reporting-and-allowances).

## Embedding and lifecycle

1. Configure `mqtt.Options.AuthenticateNamespace` before `mqtt.New`. Return
   an existing handle and a nonempty authenticated principal. Use
   `RegisterNamespaceScope(scope, acl, limits)` on every member. Credentials
   must resolve to a handle owned by that server.
2. Configure `cluster.Options` with the same group gossip key and peer TLS.
   For persistence use `cluster.OpenRaftStore(dir, &opts, true)` per member
   and `cluster.NewStateStore(pool, prefix)` for the shared store. Close the
   store handles after the broker stops.
3. Create one `cluster.New(server, opts)`, add it with `server.AddHook`,
   call `node.Start()` and then `server.Serve()`. Check every returned error.
   Wait for `node.CheckReady(ctx)`. The leader registers locally configured
   scopes. A member must apply the matching generation and limits, catch up
   and restore its state before admitting clients.
4. Use the handle for trusted inline operations and local counters. Inline
   calls bypass network ACLs. Keep broker-wide metrics and administrative
   operations private. Publish any tenant-specific dollar-system notices
   locally on each serving member.

| Operation | Effect |
| --- | --- |
| `node.SetNamespaceSuspended(ctx, scope, true)` | Commits a pause, blocks traffic and disconnects live clients across the group |
| `ns.SetACL(acl)` | Replaces the local policy for subsequent checks. For revocation, pause, update all resolvers and ACLs, then resume |
| `node.SetNamespaceSuspended(ctx, scope, false)` | Resumes the same generation and its retained state |
| `node.DrainNamespace(ctx, scope, opts)` | Moves this member's sessions for one tenant. Other tenants stay available. Call `EndNamespaceDrain(scope)` to accept connections here again |
| `node.Drain(ctx, opts)` | Drains the whole member before replacement. Inspect both the error and the failed migration count |
| `node.DeleteNamespace(ctx, scope)` | Irreversibly retires the generation, releases its local views and purges its Valkey hash, leaving a retirement marker |

Distributed pause, resume and deletion wait for acknowledgments from
voters captured before the command. A timeout can mean that a command
committed while a voter was unreachable. Retry the same operation and
scope. Remove retired credentials from configuration. Replacement requires
a strictly higher generation. Calling `ns.Close()` only releases the local
registration. Do not use it as a distributed delete.

## Recovery and delivery boundaries

The registry shares one Raft group. Peer queues have frame and byte
limits, rotate among active namespaces and reserve capacity for control
traffic. The forwarding path retains the existing cluster's delivery
semantics. Route convergence takes time and a full queue, a broken link or
a failover can lose a publication. A PUBACK does not guarantee replication
to every subscriber or a durable Valkey write.

During takeover, a lost claim reply can be recovered from the local registry.
If replication is also delayed beyond `ClaimTimeout`, the previous owner may
drop the session before the claimant sees the committed claim. The claimant
refuses the connection if it still cannot confirm ownership after the
[recovery wait](rpc.go).

A member confirming its ownership can recover its persisted sessions.
After a member leaves both gossip and the voters, the leader waits out the
lease, checks the previous owner and exact epoch and adopts valid saved
sessions. A client can also trigger takeover by reconnecting. Disconnects
and releases from earlier epochs cannot release a newer claim.

Valkey stores snapshots of persistent sessions and versioned retained
values. A failed checkpoint blocks that scope and
affects node readiness while the broker retries. Plan for Valkey
availability, backup, retention and write volume. A pending will already
captured at disconnect can survive migration or restart. A process crash
before disconnect processing can prevent the will from being recorded.
Embedded applications can install the [tenant hook](../hooks/tenant/README.md)
for per-client and group publish limits, per-session subscription limits,
usage reporting and a shared monthly egress hold. The host owns billing,
allocation across customer accounts and policy distribution. The example
CLI credential file supports session, connection and storage quotas.

### Storage configuration

For example, add this property to a tenant in `MQTT_NAMESPACE_FILE`.

```json
"storage": {
  "max_retained_messages": 1000,
  "max_retained_bytes": 10485760,
  "max_queued_bytes": 16777216
}
```

These are hard logical ceilings for the whole namespace. A capped session
updates its charge in the same operation as its checkpoint. Even a clean
session accounts for outstanding QoS work while connected, without saving
a replayable session. Capped retained writes commit on the originating
member. Peers check the stored version before installing a replica.
Deletion removes the record and version so churning topics cannot create
an unbounded list of deletion markers. Snapshots reconcile missed deletes.
Unretained QoS 0 traffic requires no storage calls unless it generates
other state changes. Budget for Valkey latency on storage mutations.

### Incremental offline queues

With `max_queued_bytes` enabled, the session checkpoint holds connection
metadata, subscriptions and the delayed will. Inflight records live in
separate fields of the same generation hash. Each insert, QoS transition,
acknowledgement or expiry updates one packet, its replay links and both
byte totals under the owning epoch in a single Valkey script. Replacing a
packet keeps its position. The list also preserves order across packet ID
wraparound. Retiring the generation removes all fields together.

After a quota refusal the owner checks the proposed charge before encoding
the next packet. This check reserves nothing. If space is available, the
write checks the limit again atomically. A smaller packet can fit immediately.
The broker still rebuilds the full list on an ownership change or after a
store outage. Size recovery timeouts for the largest permitted session.

On a coordinated upgrade, a capped session with the earlier embedded queue
is converted when its owner first checkpoints it. Older binaries cannot
replay the separate fields. Stop older writers before opening a capped
generation with this version and take a backup before upgrading. Uncapped
sessions keep the original checkpoint format.

See [the embedded example and refusal semantics](../hooks/tenant/README.md#distributed-storage-limits).

## Verification

```sh
go test -mod=readonly -race -count=1 ./...
go test -mod=readonly -race -count=3 -run 'TestDistributedNamespace|TestTenant|TestNamespace' . ./cmd/cluster ./cluster
go vet -mod=readonly ./...
```

For opt-in wire tests use an otherwise idle disposable group with the
example usernames and ACLs. Run inside its private network. Set
`MQTT_TEST_ALPHA_PASSWORD` and `MQTT_TEST_BETA_PASSWORD` through the test
environment. Address order determines which brokers the tests contact.

```sh
export MQTT_TEST_NAMESPACE_ADDRS=broker-0:1883,broker-1:1883,broker-2:1883
go test -count=1 -v -run '^TestNamespaceLive$' ./cluster
MQTT_TEST_ALPHA_CLIENT_LIMIT=100 go test -count=1 -v -run '^TestNamespaceLiveLimits$' ./cluster

export MQTT_TEST_RECOVERY_TOKEN="recovery-$(date +%s)"
MQTT_TEST_RECOVERY_PHASE=seed go test -count=1 -v -run '^TestNamespaceLiveRecovery$' ./cluster
# Drain the first broker or restart the test group with its existing data.
MQTT_TEST_RECOVERY_PHASE=resume go test -count=1 -v -run '^TestNamespaceLiveRecovery$' ./cluster
```

The recovery test queues distinct QoS 1 payloads for two tenants sharing
one client ID on the first address. It resumes both on the second address.
Use a fresh token each run. The wire tests use plain MQTT and synthetic
credentials on an isolated network.
