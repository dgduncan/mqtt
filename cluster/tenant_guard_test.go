// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
	"github.com/rs/xid"
	"github.com/stretchr/testify/require"
)

func guardLedger(t *testing.T) *tenant.Ledger {
	t.Helper()
	var db redis.UniversalClient
	if addr := os.Getenv("MQTT_TEST_TENANT_VALKEY_ADDR"); addr != "" {
		db = redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = db.Close() })
		require.NoError(t, db.Ping(context.Background()).Err())
	} else {
		db = testStateStore(t).db
	}
	l, err := tenant.NewLedger(db, "test-"+xid.New().String())
	require.NoError(t, err)
	return l
}

func guardTenant(t *testing.T, nodes []*sharedNode, s mqtt.NamespaceScope, opts tenant.Options) []*tenant.Hook {
	t.Helper()
	var hooks []*tenant.Hook
	for i, n := range nodes {
		opts.Members, opts.MemberIndex = len(nodes), i
		ns, h, err := tenant.Register(n.server, s, func(_ mqtt.NamespaceIdentity, _, topic string, _ bool) bool { return topic != "denied" }, mqtt.NamespaceLimits{}, opts)
		require.NoError(t, err)
		n.credentials.Store(s.ID, ns)
		hooks = append(hooks, h)
	}
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if !n.cluster.NamespaceReady(s) {
				return false
			}
		}
		return true
	}, waitFor, tick)
	return hooks
}

func TestDistributedTenantGuard(t *testing.T) {
	nodes := sharedGroup(t, mqtt.NamespaceLimits{})
	s := mqtt.NamespaceScope{ID: "guard", Generation: 2}
	hooks := guardTenant(t, nodes, s, tenant.Options{
		Ledger: guardLedger(t), Guardrails: &tenant.Guardrails{Mode: tenant.Enforce,
			ClientBytes: tenant.Rate{PerSecond: 1, Burst: 60}, ImmediatePerSecond: 6,
			Cooldowns: []time.Duration{30 * time.Second}, ResetAfter: time.Minute},
		Now: func() time.Time { return time.Unix(1000, 0) },
	})
	pub, _ := nodes[0].connect(t, s, "sender")
	other, _ := nodes[1].connect(t, beta, "sender")
	var total int
	send := func(topic string, qos byte, size int, code packets.Code) {
		t.Helper()
		pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos, Retain: true}, ProtocolVersion: 5,
			TopicName: topic, Payload: bytes.Repeat([]byte{'p'}, size)}
		if qos > 0 {
			pk.PacketID = pub.nextID()
		}
		var buf bytes.Buffer
		require.NoError(t, pk.PublishEncode(&buf))
		pub.write(buf.Bytes())
		total += buf.Len()
		if qos > 0 {
			ack := pub.expect([]byte{0, packets.Puback, packets.Pubrec}[qos])
			require.Equal(t, pk.PacketID, ack.PacketID)
			require.Equal(t, code.Code, ack.ReasonCode)
		}
	}
	send("ok", 1, 1, packets.CodeSuccess)
	accepted := total
	send("denied", 1, 128, packets.ErrNotAuthorized)
	for qos := byte(0); qos <= 2; qos++ {
		send("refused", qos, 128, packets.ErrQuotaExceeded)
	}
	// Only send the fixed header. A read of the advertised body would hang.
	pub.write([]byte{0x30, 0x80, 0x01})
	require.Equal(t, packets.ErrQuotaExceeded.Code, pub.expect(packets.Disconnect).ReasonCode)
	require.Equal(t, tenant.Attempts{Count: 6, Bytes: int64(total + 131)}, hooks[0].DeviceAttempts(s.ID, "sender"))
	snap := hooks[0].Snapshot()
	require.EqualValues(t, accepted, snap.BytesIn)
	require.EqualValues(t, 1, snap.PublishIn)
	require.EqualValues(t, 3, snap.Rejected)
	require.EqualValues(t, 1, hooks[0].GuardStats().Disconnected)
	for _, n := range nodes {
		_, exists := n.view(s).server.Topics.Retained.Get("refused")
		require.False(t, exists)
		_, ack, err := dial(t, n.node, "sender", connectOptions{user: s.ID})
		require.NoError(t, err)
		require.Equal(t, packets.ErrConnectionRateExceeded.Code, ack.ReasonCode)
	}
	other.publish("ok", []byte("still here"), 1)
	sibling, _ := nodes[2].connect(t, s, "sibling")
	sibling.publish("ok", []byte("same credentials"), 1)
	// A rejected reconnect must not take the active owner's session.
	hooks[0].OnGuardDisconnect(s.ID, "sibling", mqtt.Admission{Action: mqtt.Disconnect, Reason: tenant.ReasonFlood})
	_, ack, err := dial(t, nodes[1].node, "sibling", connectOptions{user: s.ID})
	require.NoError(t, err)
	require.Equal(t, packets.ErrConnectionRateExceeded.Code, ack.ReasonCode)
	sibling.publish("ok", []byte("still here"), 1)
	require.Eventually(t, func() bool { return hooks[2].Snapshot().PublishIn == 2 }, waitFor, tick)
}

func TestTenantGuardObserve(t *testing.T) {
	nodes := sharedGroup(t, mqtt.NamespaceLimits{})
	s := mqtt.NamespaceScope{ID: "observe", Generation: 2}
	hooks := guardTenant(t, nodes, s, tenant.Options{
		PublishRatePerSecond: 1, Now: func() time.Time { return time.Unix(1000, 0) },
		Guardrails: &tenant.Guardrails{ImmediatePerSecond: 2, EventBuffer: 2},
	})
	pub, _ := nodes[0].connect(t, s, "device")
	for i := range 3 {
		pub.publish("ok", []byte(fmt.Sprint(i)), 1)
	}
	require.Eventually(t, func() bool { return hooks[0].Snapshot().Rejected == 2 }, waitFor, tick)
	stats := hooks[0].GuardStats()
	require.EqualValues(t, 3, stats.Attempts)
	require.EqualValues(t, 2, stats.Decisions[tenant.ReasonFlood])
	require.Zero(t, stats.Disconnected)
	require.EqualValues(t, 1, hooks[0].Snapshot().PublishIn)
}

func TestTenantGuardTransport(t *testing.T) {
	nodes := sharedGroup(t, mqtt.NamespaceLimits{})
	s := mqtt.NamespaceScope{ID: "transport", Generation: 1}
	hooks := guardTenant(t, nodes, s, tenant.Options{Guardrails: &tenant.Guardrails{
		Mode: tenant.Enforce, IdleTimeout: 2 * time.Second, WriteTimeout: 200 * time.Millisecond,
		TenantDeliveryBytes: tenant.Rate{PerSecond: 3 << 20, Burst: 3 << 20}, SubscriptionChanges: tenant.Rate{PerSecond: 0.01, Burst: 1},
	}})
	idle, _ := nodes[0].connect(t, s, "idle")
	pub, _ := nodes[0].connect(t, s, "pub")
	sub, _ := nodes[1].connect(t, s, "subscriber")
	slow, _ := nodes[2].connect(t, s, "slow")
	sub.subscribe("t", 0)
	slow.subscribe("t", 0)
	require.Eventually(t, func() bool {
		v := nodes[0].view(s)
		return len(v.remote.filters("n2")) == 1 && len(v.remote.filters("n3")) == 1
	}, waitFor, tick)
	for i := 0; i < 14; i++ {
		if i < 8 {
			idle.write([]byte{0xc0, 0})
			idle.expect(packets.Pingresp)
		}
		pub.publish("t", []byte("ok"), 1)
		expectTenant(t, sub, "ok")
		time.Sleep(250 * time.Millisecond)
	}
	require.EqualValues(t, 1, hooks[0].GuardStats().Decisions[tenant.ReasonIdle])
	require.EqualValues(t, 1, hooks[2].GuardStats().Decisions[tenant.ReasonStalled])
	require.Zero(t, hooks[1].GuardStats().Disconnected)
	require.EqualValues(t, 14, hooks[1].Snapshot().PublishOut)
	// Unsubscribe shares the same device budget, even with a different filter.
	sub.write([]byte{0xa2, 6, 0, 2, 0, 0, 1, 'x'})
	require.Equal(t, packets.ErrQuotaExceeded.Code, sub.expect(packets.Disconnect).ReasonCode)
	require.EqualValues(t, 1, hooks[1].GuardStats().Decisions[tenant.ReasonChurn])
}

// Price the final copy at the receiving member, including a retained replay
// and the retransmission of an unacknowledged QoS 1 packet after takeover.
func TestTenantGuardDeliveryReplay(t *testing.T) {
	nodes := sharedGroupWithStore(t, mqtt.NamespaceLimits{}, testStateStore(t))
	s := mqtt.NamespaceScope{ID: "replay", Generation: 1}
	hooks := guardTenant(t, nodes, s, tenant.Options{Guardrails: &tenant.Guardrails{
		Mode: tenant.Observe, TenantDeliveryBytes: tenant.Rate{PerSecond: 3, Burst: 3}, EventBuffer: 8,
	}})
	pub, _ := nodes[0].connect(t, s, "source")
	pub.publishRetained("state", []byte("retained"))
	require.Eventually(t, func() bool { _, ok := nodes[1].view(s).server.Topics.Retained.Get("state"); return ok }, waitFor, tick)
	sub, _ := nodes[1].connect(t, s, "device")
	sub.subscribe("state", 1)
	retained := sub.expect(packets.Publish)
	require.Equal(t, "retained", string(retained.Payload))
	require.True(t, retained.FixedHeader.Retain)
	if retained.FixedHeader.Qos == 1 {
		sub.write([]byte{0x40, 2, byte(retained.PacketID >> 8), byte(retained.PacketID)})
	}
	require.Eventually(t, func() bool { return len(nodes[0].view(s).remote.filters("n2")) == 1 }, waitFor, tick)
	pub.publish("state", []byte("unacked"), 1)
	first := sub.expect(packets.Publish)
	require.EqualValues(t, 1, first.FixedHeader.Qos)
	require.NoError(t, sub.conn.Close())
	require.Eventually(t, func() bool { cl, ok := nodes[1].view(s).server.Clients.Get("device"); return ok && cl.Closed() }, waitFor, tick)
	moved, resumed := nodes[2].connect(t, s, "device")
	require.True(t, resumed)
	retry := moved.expect(packets.Publish)
	require.Equal(t, first.PacketID, retry.PacketID)
	require.True(t, retry.FixedHeader.Dup)
	for i, want := range []int{0, 2, 1} {
		h := hooks[i]
		require.Eventually(t, func() bool { return h.Snapshot().PublishOut == int64(want) }, waitFor, tick)
		require.EqualValues(t, want, h.GuardStats().Decisions[tenant.ReasonDelivery])
		var measured int64
		for range want {
			e := <-h.GuardEvents()
			require.Equal(t, tenant.ReasonDelivery, e.Decision.Reason)
			measured += int64(e.Observed)
		}
		require.Equal(t, measured, h.Snapshot().BytesOut)
	}
}
