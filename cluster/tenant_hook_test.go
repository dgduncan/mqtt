// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"context"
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

// A single ingress on member zero fans out on the other two. Only the two
// final writes spend the egress allowance. The other tenant uses the same
// client IDs and topics and must keep publishing while this one is held.
func TestDistributedNamespaceUsageHook(t *testing.T) {
	nodes := sharedGroup(t, mqtt.NamespaceLimits{})
	var db redis.UniversalClient
	if addr := os.Getenv("MQTT_TEST_TENANT_VALKEY_ADDR"); addr != "" {
		// Opt in only with an isolated test endpoint. Every run gets a new key.
		db = redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = db.Close() })
	} else {
		db = testStateStore(t).db
	}
	l, err := tenant.NewLedger(db, "test-"+xid.New().String())
	require.NoError(t, err)
	ctx := context.Background()
	s := mqtt.NamespaceScope{ID: "metered", Generation: 3}
	now := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	var hooks []*tenant.Hook
	acl := func(i mqtt.NamespaceIdentity, id, topic string, write bool) bool {
		return i.Namespace.Scope() == s && topic != "denied"
	}
	for i, n := range nodes {
		ns, h, err := tenant.Register(n.server, s, acl, mqtt.NamespaceLimits{MaxClients: 3}, tenant.Options{
			MemberIndex: i, Members: 3, MaxSubscriptions: 1, Ledger: l, Now: func() time.Time { return now },
			Allowance: &tenant.Allowance{PeriodStart: now, Revision: 1, BytesOutLimit: 280},
		})
		require.NoError(t, err)
		_, err = n.server.RegisterNamespaceWithHook(mqtt.NamespaceScope{ID: s.ID, Generation: 4}, acl, mqtt.NamespaceLimits{}, h)
		require.ErrorIs(t, err, mqtt.ErrNamespaceInvalid)
		_, err = h.Sync(ctx)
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
	pub, _ := nodes[0].connect(t, s, "sender")
	other, _ := nodes[0].connect(t, beta, "sender")
	sub1, _ := nodes[1].connect(t, s, "one")
	sub2, _ := nodes[2].connect(t, s, "two")
	control, _ := nodes[1].connect(t, beta, "one")
	control.subscribe("events", 0)
	sub2.subscribe("events", 0)
	req := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, ProtocolVersion: 5, PacketID: sub1.nextID(),
		Filters: packets.Subscriptions{{Filter: "denied"}, {Filter: "events"}, {Filter: "events"}, {Filter: "extra"}}}
	var buf bytes.Buffer
	require.NoError(t, req.SubscribeEncode(&buf))
	sub1.write(buf.Bytes())
	require.Equal(t, []byte{packets.ErrNotAuthorized.Code, 0, 0, packets.ErrQuotaExceeded.Code}, sub1.expect(packets.Suback).ReasonCodes)
	_, ack, err := dial(t, nodes[0].node, "over", connectOptions{user: s.ID})
	require.NoError(t, err)
	require.Equal(t, packets.ErrQuotaExceeded.Code, ack.ReasonCode)
	require.Eventually(t, func() bool {
		v := nodes[0].view(s)
		return len(v.remote.filters("n2")) == 1 && len(v.remote.filters("n3")) == 1 && len(nodes[0].view(beta).remote.filters("n2")) == 1
	}, waitFor, tick)
	payload := bytes.Repeat([]byte{'p'}, 128)
	pub.publish("events", payload, 1)
	var delivered int64
	for _, cl := range []*client{sub1, sub2} {
		pk, ok := cl.read(waitFor)
		require.True(t, ok)
		require.Equal(t, packets.Publish, pk.FixedHeader.Type)
		require.Equal(t, payload, pk.Payload)
		require.GreaterOrEqual(t, pk.FixedHeader.Remaining, 128)
		require.Less(t, pk.FixedHeader.Remaining, 16384)
		delivered += int64(pk.FixedHeader.Remaining + 3)
	}
	t.Logf("two subscriber writes measured %d bytes", delivered)
	// A six-byte topic, packet ID and 128 bytes of payload total 142
	// bytes on ingress. Measure subscriber properties from the wire.
	require.Eventually(t, func() bool {
		return hooks[0].Snapshot().PublishIn == 1 && hooks[1].Snapshot().PublishOut == 1 && hooks[2].Snapshot().PublishOut == 1
	}, waitFor, tick)
	for _, h := range hooks {
		_, err = h.Sync(ctx)
		require.NoError(t, err)
	}
	total, err := hooks[0].Sync(ctx)
	require.NoError(t, err)
	require.Equal(t, tenant.Counters{BytesIn: 142, BytesOut: delivered, PublishIn: 1, PublishOut: 2, Rejected: 2}, total)
	require.True(t, hooks[0].Held())
	pub.publish("events", []byte("qos 0"), 0)
	for _, qos := range []byte{1, 2} {
		pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos, Retain: true}, ProtocolVersion: 5, PacketID: pub.nextID(), TopicName: "events", Payload: []byte("held")}
		buf.Reset()
		require.NoError(t, pk.PublishEncode(&buf))
		pub.write(buf.Bytes())
		ack, ok := pub.read(waitFor)
		require.True(t, ok)
		require.Equal(t, []byte{0, packets.Puback, packets.Pubrec}[qos], ack.FixedHeader.Type)
		require.Equal(t, pk.PacketID, ack.PacketID)
		require.Equal(t, packets.ErrQuotaExceeded.Code, ack.ReasonCode)
	}
	require.EqualValues(t, 4, hooks[0].Snapshot().Rejected)
	_, found := nodes[0].view(s).server.Topics.Retained.Get("events")
	require.False(t, found)
	other.publish("events", []byte("other"), 1)
	expectTenant(t, control, "other")
	require.NoError(t, nodes[0].view(s).namespace.Publish("events", []byte("host"), false, 0))
	expectTenant(t, sub1, "host")
	expectTenant(t, sub2, "host")
	require.EqualValues(t, 1, hooks[0].Snapshot().PublishIn)
	require.Eventually(t, func() bool { return hooks[1].Snapshot().PublishOut == 2 && hooks[2].Snapshot().PublishOut == 2 }, waitFor, tick)
}
