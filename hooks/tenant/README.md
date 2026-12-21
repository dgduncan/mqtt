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
import "github.com/dgduncan/mqtt/v3/hooks/tenant"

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

## Tests

```sh
go test -race ./hooks/tenant
go test -race -count=3 -run '^TestDistributedNamespaceUsageHook$' ./cluster
```

The wire test runs three broker instances and uses an in-memory test store
by default. Set `MQTT_TEST_TENANT_VALKEY_ADDR` to a disposable private
Valkey endpoint such as `127.0.0.1:6379` for the same test against a real
server. Each run writes a new test hash.
