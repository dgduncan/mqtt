# Tenant policy and usage hook

An embedded broker can meter each namespace, reject excess traffic and
share egress usage through Valkey. Use one hook per namespace generation
on each member. The hook has no application, plan or billing dependency.
It receives sizes and policy events after authentication. It cannot mutate
packets, bypass ACLs or select the tenant.

## Registration

Create one ledger from the application's Redis or Valkey pool for the
whole broker group. Use a prefix unique to that group. Attach the hook
when registering each namespace, before exposing its credentials.

```go
import "github.com/upperz-llc/mqtt/v3/hooks/tenant"

// server has a namespace authenticator and the shared cluster coordinator.
// ctx has a deadline. db, acl, memberIndex and scope come from the host.
ledger, err := tenant.NewLedger(db, "free-cell-1")
if err != nil {
    return err
}
now := time.Now().UTC()
start := time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
ns, usage, err := tenant.Register(server, scope, acl,
    mqtt.NamespaceLimits{MaxClients: 100, MaxSessions: 200},
    tenant.Options{
        Members: 3, MemberIndex: memberIndex,
        PublishRatePerSecond: 50, TenantPublishRatePerSecond: 500,
        MaxSubscriptions: 100,
        Ledger: ledger, MaxSyncAge: 30 * time.Second,
        Allowance: &tenant.Allowance{
            PeriodStart: start, Revision: 1, BytesOutLimit: 1 << 30,
        },
    })
if err != nil {
    return err
}
if _, err := usage.Sync(ctx); err != nil {
    // Keep the handle for retry. A capped hook starts with publishing held.
    return err
}
// Associate ns with the host's authenticated credentials and retain usage.
```

The 1 GiB allocation is illustrative. Applications choose their own limits.
The existing [cluster coordinator](../../cluster/MULTITENANCY.md) enforces
the online and persistent session counts in Raft. This hook adds the
following checks.

- Each member uses a local, per-client token bucket that survives local
  reconnects. A client moving to a different member sees that member's
  bucket. Use the tenant rate to bound the aggregate.
- The tenant's one-second burst and refill rate are split by a fixed set of
  unique zero-based member slots. A rate of 500 over three members gives
  shares of 167, 167 and 166. Idle shares stay with their owner. A rate below
  the number of members can leave some slots unable to publish. A restart
  starts with a fresh burst. Change the slot count in a coordinated rollout.
- A subscription limit applies to each session. Replacements do not consume
  slots. ACL failures and invalid filters retain their own error codes.
- A publish refusal drops QoS 0, answers MQTT 5 QoS 1 or 2 with quota
  exceeded in PUBACK or PUBREC, and closes an MQTT 3.1.1 connection for
  refused QoS 1 or 2.

Zero disables a rate or subscription limit. Omit the allowance for an
uncapped tenant. A configured allowance of zero bytes blocks new publishes.

## Distributed storage limits

Register the following example on each member of a cluster backed by the
same `cluster.StateStore`. The three ceilings apply once to a namespace
generation across all members. A zero value disables that ceiling.

```go
limits := mqtt.NamespaceLimits{MaxClients: 100, MaxSessions: 200}
opts.Storage = &tenant.StorageLimits{
    MaxRetainedMessages: 1_000,
    MaxRetainedBytes:    10 << 20,
    MaxQueuedBytes:      16 << 20,
}
ns, usage, err := tenant.Register(server, scope, acl, limits, opts)
if err != nil {
    return err
}
```

Supply the storage settings through `Options.Storage` or directly through
`mqtt.NamespaceLimits.Storage`. Conflicting values fail registration.
The coordinator needs a shared state store even if a usage ledger is
already configured. Raft records the limits at registration. Configure
all members identically before activating a new namespace. There is no
live quota change or import of older generations.

The broker checks the budget and writes the record in one atomic Valkey
operation. This works independently of the monthly usage sync interval
and the traffic guard's observation mode.

- A retained topic counts once across replicas. Overwriting a topic
  replaces its previous charge. When a retained write cannot fit,
  subscribers still get the live publication and the previous retained
  value stays in place. Empty retained payloads and expiry release space.
  The broker checks retained wills when it publishes them.
- Queued storage covers outstanding QoS deliveries, including offline
  copies, and persistent handshake state. Each subscriber copy consumes
  capacity. The broker declines the newest copy when full. Previously
  admitted entries stay available for replay. Completing the handshake,
  expiry and clean starts free space. The session's ownership epoch
  prevents stale releases after migration.
- A nonzero `MaxQueuedBytes` enables [incremental queue storage](../../cluster/MULTITENANCY.md#incremental-offline-queues).
  Ordinary queue changes write one packet at a time. After a refusal
  the broker checks the next charge before sending another payload.
  Setting the limit to zero leaves the original snapshot behavior in place.
- Charges estimate storage using packet metadata, payload, topic, client
  identifiers and properties. Physical memory, replica copies and database
  overhead require separate capacity planning. The byte ceilings are
  independent of metered ingress and egress.

Read the shared totals with `stateStore.StorageUsage(ctx, scope)`. The
result contains `RetainedMessages`, `RetainedBytes` and `QueuedBytes`.
Members also report storage refusals through the existing quota and
dropped-delivery counters. An unavailable store blocks the affected
namespace until the broker can reconcile it.

## Reporting and allowances

| API | Meaning |
| --- | --- |
| `Snapshot()` | Cumulative local counters for this hook instance |
| `Activity()` | Local last connection change time and current connected count |
| `TakeUsage()` | Cumulative local counters plus local deltas by UTC month since the previous take |
| `Sync(ctx)` | Flush local changes to Valkey and read the current month's group totals |
| `ledger.Totals(ctx, scope, at)` | Group totals through each member's last successful write for the month containing `at` |
| `FlushRequested()` | Buffered notification to schedule an early checkpoint |
| `SetAllowance(a)` | Apply a newer absolute ceiling for the current month, or lift the cap with `Unlimited: true` |
| `Held()` | Whether the egress policy currently blocks new client publishes |

Call Sync on every member from the application's periodic worker, for
example every five seconds, including for members with subscribers only.
Also service flush requests and perform a final sync after disconnects.
Bound each call with a context deadline. No packet callback performs a
Valkey operation. No per-tenant worker is started by the hook.

The allowance uses the current generation's lifetime egress **within the
UTC month**. Set the ceiling to the amount already accounted for in that
counter plus the new remaining allocation. Keep the same baseline across
member restarts. Apply the same allowance revision on every member. Older
or conflicting revisions are rejected. A capped hook waits for the next
period's grant at rollover. With a ledger, the hook also holds publishes
until its first successful sync and whenever its last sync is too old.

This is a **soft egress limit**. The local count updates on each subscriber
write. Remote counters advance at sync. Traffic between syncs, fan-out,
retained replay, retries and previously queued messages can exceed the
limit. It protects new publish admission and does not disconnect subscribers.
An account spanning several namespaces needs a control plane to divide
credit or reconcile the account balance.

Count accepted client publishes once at ingress. Count each successful
subscriber packet write at its final MQTT size, including properties.
Peer copies and inline host publishes add no ingress. A host notification
sent to a real subscriber still adds egress. Connection time is split by
UTC month with fractional seconds carried across samples.

The Valkey hash is scoped by group prefix, encoded tenant ID, generation
and month. One sequence per process instance makes retries safe after a
lost reply. The hash expires after 93 days without writes. Usage is kept
separate from session state and survives a namespace purge for reporting.
The host must handle its data retention and erasure policy.

Use one source for billing. If using local TakeUsage deltas, journal each
member's samples with independent retry identities. Never add Sync totals
to those same samples. TakeUsage hands off a delta only once. Sync retries
do not consume it. A crash can lose changes since the last successful
checkpoint. The shared counter is not an invoice journal.

## Optional tenant guardrails

Set `Options.Guardrails` when registering the namespace. Nil leaves the
new policies disabled. A non-nil configuration starts in `Observe` by
default. The hook copies the configuration, including the cooldown slice.
All members should use the same profile and distinct member slots.

This sample matches the free-tier experiment. The application still sets
the accepted-publish limits to 50 per client and 500 per tenant in Options.

```go
guards := &tenant.Guardrails{
    Mode: tenant.Observe, MaxDevices: 1024, EventBuffer: 64,
    ReportPerSecond: 100,
    SustainedPerSecond: 200, ConsecutiveSeconds: 3,
    ImmediatePerSecond: 1000,
    ClientBytes: tenant.Rate{PerSecond: 2 << 20, Burst: 8 << 20},
    TenantBytes: tenant.Rate{PerSecond: 10 << 20, Burst: 32 << 20},
    ClientConnects: tenant.Rate{PerSecond: 0.5, Burst: 5},
    TenantConnects: tenant.Rate{PerSecond: 20, Burst: 100},
    IdleTimeout: 10 * time.Minute,
    Cooldowns: []time.Duration{
        5 * time.Second, 30 * time.Second, 2 * time.Minute,
        10 * time.Minute, 30 * time.Minute,
    },
    ResetAfter: 30 * time.Minute,
}
```

Use `tenant.Enforce` to apply proposed actions. Existing subscription,
accepted-publish and monthly allowance limits apply in both modes. No
mode changes the broker's maximum packet size. The broker counts the
first byte, the actual Remaining Length encoding and the body.

### Traffic and admission

- `GuardStats` counts PUBLISH attempts and declared wire sizes after a
  valid fixed header, including oversized, incomplete and ACL-denied
  frames. A header alone can trigger a flood disconnect. A soft refusal
  still decodes the body for protocol checks, aliases, ACLs and packet IDs.
  MQTT 5 uses 0x97 for negative PUBACK or PUBREC. QoS 0 gets no reply.
  MQTT 3.1.1 closes on refused QoS 1 or 2. Oversize errors take precedence.
- The report and sustained thresholds use adjacent one-second windows
  anchored at the first attempt. The immediate threshold uses a rolling
  second, keeping up to that many timestamps per active device. Idle
  records expire after at least two seconds and a full bucket refill.
  `DeviceAttempts` reports the local record for a principal and client ID.
- Client byte, connect and subscription-change budgets are local.
  `SubscriptionChanges` counts SUBSCRIBE and UNSUBSCRIBE packets together.
  Tenant rates and bursts are split between fixed member slots. A fleet
  landing on one member can exhaust that share while other members have
  credit. A frame over its byte burst can never fit. Size bursts for the
  maximum legitimate frame on **each** member.
- `GuardStats().Decisions` uses fixed reason names. `PublishRefusals`
  distinguishes normal client limits, shared limits and allowance holds.
  `Snapshot` and the monthly ledger continue to meter accepted traffic.
  The nonblocking `GuardEvents()` channel carries proposed actions,
  device identity, observed value, limit and retry delay. It is nil when
  EventBuffer is zero. Count lost events with `LostEvents`. Keep device
  identifiers out of metric labels and protect this stream like user data.
- The host can set `mqtt.Options.OnNamespaceAuth` to observe the remote
  address and authentication outcome. Only successful authentication
  includes a scope. A successful identity check can still be followed by
  a refused session. Source-IP policy and proxy trust belong at the edge.

### Cooldowns and connection pressure

Cooldowns require a Ledger. Only an enforced individual flood, sustained
publish violation or subscription churn can earn a strike. A shared
budget, allowance hold, idle timeout or refused reconnect never does.
After authentication and before session takeover the broker checks the
active penalty. It records a new strike once at forced disconnect.
Observation mode makes no cooldown store calls. No packet admission
callback contacts Valkey.

The ledger uses server time, the broker group prefix, namespace ID,
generation and a digest of principal and client ID. Concurrent strikes
during a penalty coalesce. Entries reset after inactivity and the two
keys expire after `ResetAfter`. `MaxDevices` bounds the local device table
and the shared strike table separately. A full local table refuses new
tracked operations in enforcement mode. A full shared table preserves
existing strikes and reports `guard_capacity`. A failed write cannot
guarantee a penalty on another member. A failed check refuses admission
and reports `cooldown_store`. Set pool timeouts as well as `StoreTimeout`
(default 500 ms).

Optional `TenantDeliveryBytes` prices each final encoded PUBLISH, including
fan-out, retained replay and retries. A subscriber can wait up to
`MaxDeliveryWait` for reserved bytes. The default is zero. Beyond that
wait, enforcement closes the connection so persistent QoS state can be
replayed. A cancelled reservation is conservatively charged to the local
bucket. The usage meter only counts successful writes. `WriteTimeout`
bounds blocked socket writes. `IdleTimeout` counts activity in either
direction and ignores keepalive pings. Both are checked on the broker's
one-second maintenance tick.

## Tests

```sh
go test -race ./hooks/tenant
go test -race -count=1 -run '^Test(StorageLimits|IncrementalQueue)' ./cluster
go test -race -count=3 -run '^TestDistributedNamespaceUsageHook$' ./cluster
go test -race -count=1 -run 'Test(DistributedTenantGuard|TenantGuard)' ./cluster
MQTT_TEST_GUARD_PRESSURE=1 go test -v -count=1 -run '^TestTenantGuardPressure$' ./cluster
```

The wire test runs three broker instances and uses an in-memory test store
by default. Set `MQTT_TEST_TENANT_VALKEY_ADDR` to a disposable private
Valkey endpoint such as `127.0.0.1:6379` for the same test against a real
server. Each run uses an independent prefix. The optional pressure test
logs per-tenant p99 changes separately from its delivery assertions.
Compare nine healthy namespaces with and without a flooding tenth. Check
each healthy namespace against its own baseline. A passing delivery test
does not establish that every p99 increase stayed below 10%. Repeat longer
trials on dedicated nodes, alternating phase order. Validate fixed budgets
and recovery under sustained load before considering adaptive throttling.
