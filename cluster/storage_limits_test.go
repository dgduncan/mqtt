// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
	"github.com/hashicorp/raft"
	"github.com/rs/xid"
	"github.com/stretchr/testify/require"
)

func quotaStore(t *testing.T) *StateStore {
	t.Helper()
	addr := os.Getenv("MQTT_TEST_TENANT_VALKEY_ADDR")
	if addr == "" {
		return testStateStore(t)
	}
	db := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewStateStore(db, "quota-"+xid.New().String())
	require.NoError(t, err)
	return store
}

func usageOf(t *testing.T, store *StateStore, s mqtt.NamespaceScope) StorageUsage {
	t.Helper()
	u, err := store.StorageUsage(context.Background(), s)
	require.NoError(t, err)
	return u
}

func TestStorageLimitsRegistration(t *testing.T) {
	l := mqtt.NamespaceLimits{MaxClients: 100, MaxSessions: 200, Storage: mqtt.StorageLimits{
		MaxRetainedMessages: 1000, MaxRetainedBytes: 10 << 20, MaxQueuedBytes: 16 << 20}}
	f := newTenantFSM(nil)
	open := func(l mqtt.NamespaceLimits) any {
		return f.Apply(&raft.Log{Data: append(appendScope(nil, alpha), encodeNamespaceOpen(l)...)})
	}
	require.Equal(t, true, open(l))
	require.True(t, f.active(alpha, l))
	l.Storage.MaxQueuedBytes++
	require.Equal(t, ErrNamespaceConflict, open(l))
	require.False(t, f.active(alpha, l))
	n := newSharedNode(t, testOptions("nostore"), mqtt.NamespaceLimits{})
	_, _, err := tenant.Register(n.server, mqtt.NamespaceScope{ID: "test", Generation: 1}, testNamespaceAllow, mqtt.NamespaceLimits{}, tenant.Options{Storage: &l.Storage})
	require.ErrorIs(t, err, mqtt.ErrNamespaceStorage)
}

func testNamespaceAllow(mqtt.NamespaceIdentity, string, string, bool) bool { return true }

func TestStorageLimitsRetained(t *testing.T) {
	store := quotaStore(t)
	nodes := sharedGroupWithStore(t, mqtt.NamespaceLimits{}, store)
	l := tenant.StorageLimits{MaxRetainedMessages: 1, MaxRetainedBytes: 4096}
	s := mqtt.NamespaceScope{ID: "limited", Generation: 1}
	hooks := guardTenant(t, nodes, s, tenant.Options{Storage: &l})
	ctx := context.Background()
	// Writers on different members compete for the last logical topic.
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, n := range nodes {
		wg.Go(func() {
			<-start
			if err := n.view(s).namespace.Publish(fmt.Sprintf("t%d", i), []byte("first"), true, 0); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	require.EqualValues(t, 2, hooks[0].Snapshot().Rejected+hooks[1].Snapshot().Rejected+hooks[2].Snapshot().Rejected)
	first := usageOf(t, store, s)
	require.EqualValues(t, 1, first.RetainedMessages)
	require.Positive(t, first.RetainedBytes)
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if n.view(s).server.Topics.Retained.Len() != 1 {
				return false
			}
		}
		return true
	}, waitFor, tick)
	var topic string
	for k := range nodes[0].view(s).server.Topics.Retained.GetAll() {
		topic = k
	}
	for _, n := range nodes {
		_, ok := n.view(s).server.Topics.Retained.Get(topic)
		require.True(t, ok)
	}
	ns := nodes[1].view(s).namespace
	require.NoError(t, ns.Publish(topic, []byte("larger value"), true, 0))
	more := usageOf(t, store, s)
	require.EqualValues(t, 1, more.RetainedMessages)
	require.Equal(t, first.RetainedBytes+14, more.RetainedBytes)
	require.NoError(t, ns.Publish(topic, []byte("x"), true, 0))
	less := usageOf(t, store, s)
	require.Equal(t, first.RetainedBytes-8, less.RetainedBytes)
	// A refused replacement still reaches a live subscriber. The previous
	// retained value must survive on all brokers and in durable storage.
	reader, _ := nodes[1].connect(t, s, "reader")
	reader.subscribe(topic, 0)
	expectTenant(t, reader, "x")
	huge := bytes.Repeat([]byte{'b'}, 4096)
	pub, _ := nodes[1].connect(t, s, "sender")
	pub.publishRetained(topic, huge)
	expectTenant(t, reader, string(huge))
	require.Equal(t, less, usageOf(t, store, s))
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			pk, ok := n.view(s).server.Topics.Retained.Get(topic)
			if !ok || string(pk.Payload) != "x" {
				return false
			}
		}
		return true
	}, waitFor, tick)
	pub.publishRetained(topic, nil)
	expectTenant(t, reader, "")
	require.Equal(t, StorageUsage{}, usageOf(t, store, s))
	// A late snapshot must not resurrect a deleted value. Repeated
	// create/delete pairs must not leave one durable marker per topic.
	v := nodes[1].view(s)
	require.False(t, v.applyRetained(retainVersion{Time: 1, Node: "n3"}, false, packets.Packet{TopicName: topic, Payload: []byte("stale")}))
	_, exists := v.server.Topics.Retained.Get(topic)
	require.False(t, exists)
	for i := range 10 {
		name := fmt.Sprint("temporary/", i)
		require.NoError(t, ns.Publish(name, []byte("x"), true, 0))
		require.NoError(t, ns.Publish(name, nil, true, 0))
	}
	for _, field := range store.db.HKeys(ctx, store.key(s)).Val() {
		require.NotContains(t, field, "temporary/")
	}
	require.NoError(t, ns.Publish("next", []byte("value"), true, 0))
	require.EqualValues(t, 1, usageOf(t, store, s).RetainedMessages)
	require.NoError(t, nodes[0].cluster.DeleteNamespace(ctx, s))
	require.Equal(t, StorageUsage{}, usageOf(t, store, s))
	require.Equal(t, []string{"retired"}, store.db.HKeys(ctx, store.key(s)).Val())
}

func TestStorageLimitsQueue(t *testing.T) {
	store := quotaStore(t)
	nodes := sharedGroupWithStore(t, mqtt.NamespaceLimits{}, store)
	l := tenant.StorageLimits{MaxQueuedBytes: 4096}
	s := mqtt.NamespaceScope{ID: "queues", Generation: 1}
	hooks := guardTenant(t, nodes, s, tenant.Options{Storage: &l})
	for i, n := range nodes[:2] {
		id := fmt.Sprint("offline", i)
		cl, _ := n.connect(t, s, id)
		cl.subscribe("jobs", 1)
		require.NoError(t, cl.conn.Close())
		require.Eventually(t, func() bool {
			client, ok := n.view(s).server.Clients.Get(id)
			return ok && client.Closed() && len(nodes[2].view(s).remote.filters(n.cluster.Name())) == 1
		}, waitFor, tick)
	}
	// Fan-out races two session owners for a single packet's worth of space.
	data := bytes.Repeat([]byte{'q'}, 1100)
	pub, _ := nodes[2].connect(t, s, "source")
	pub.publish("jobs", data, 1)
	require.Eventually(t, func() bool { return hooks[0].Snapshot().Dropped+hooks[1].Snapshot().Dropped == 1 }, waitFor, tick)
	u := usageOf(t, store, s)
	require.Greater(t, u.QueuedBytes, int64(2048))
	require.LessOrEqual(t, u.QueuedBytes, int64(l.MaxQueuedBytes))
	winner := -1
	for i, n := range nodes[:2] {
		id := fmt.Sprint("offline", i)
		cl, _ := n.view(s).server.Clients.Get(id)
		if cl.State.Inflight.Len() == 1 {
			require.Equal(t, -1, winner)
			winner = i
		}
	}
	require.NotEqual(t, -1, winner)
	id := fmt.Sprint("offline", winner)
	old, _ := nodes[winner].view(s).sessionRegistry().owner(id)
	resumed, present := nodes[2].connect(t, s, id)
	require.True(t, present)
	pk := resumed.expect(packets.Publish)
	require.Equal(t, data, pk.Payload)
	require.Eventually(t, func() bool {
		v := nodes[2].view(s)
		o, _ := v.sessionRegistry().owner(id)
		cp, err := v.readCheckpoint(context.Background(), id, o)
		return err == nil && cp != nil && o.Node == v.Name() && len(cp.State.Inflight) == 1
	}, waitFor, tick)
	nodes[winner].view(s).removeCheckpoint(id, old.Epoch) // late previous owner
	require.Equal(t, u, usageOf(t, store, s))
	resumed.write([]byte{0x40, 2, byte(pk.PacketID >> 8), byte(pk.PacketID)})
	require.Eventually(t, func() bool { return usageOf(t, store, s).QueuedBytes == 0 }, waitFor, tick)
	// The discarded copy was never persisted or sent after takeover.
	loser, ok := nodes[2].connect(t, s, fmt.Sprint("offline", 1-winner))
	require.True(t, ok)
	loser.write([]byte{0xc0, 0})
	got, read := loser.read(waitFor)
	require.True(t, read)
	require.Equal(t, packets.Pingresp, got.FixedHeader.Type)
	pub.publish("jobs", data, 1)
	require.Eventually(t, func() bool { return usageOf(t, store, s).QueuedBytes > 0 }, waitFor, tick)
}

func TestStorageLimitsExpiry(t *testing.T) {
	store := quotaStore(t)
	nodes := sharedGroupWithStore(t, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxRetainedMessages: 1, MaxQueuedBytes: 4096}}, store)
	sub, _ := nodes[1].connect(t, alpha, "sleeping")
	sub.subscribe("ttl", 1)
	require.NoError(t, sub.conn.Close())
	require.Eventually(t, func() bool {
		cl, ok := nodes[1].view(alpha).server.Clients.Get("sleeping")
		return ok && cl.Closed() && len(nodes[0].view(alpha).remote.filters("n2")) == 1
	}, waitFor, tick)
	pub, _ := nodes[0].connect(t, alpha, "sender")
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true},
		ProtocolVersion: 5, TopicName: "ttl", PacketID: pub.nextID(), Payload: []byte("temporary"), Properties: packets.Properties{MessageExpiryInterval: 3}}
	var buf bytes.Buffer
	require.NoError(t, pk.PublishEncode(&buf))
	pub.write(buf.Bytes())
	pub.expect(packets.Puback)
	require.Eventually(t, func() bool {
		u := usageOf(t, store, alpha)
		return u.RetainedMessages == 1 && u.QueuedBytes > 0
	}, waitFor, tick)
	moved, present := nodes[2].connect(t, alpha, "sleeping")
	require.True(t, present)
	replay := moved.expect(packets.Publish)
	require.Equal(t, "ttl", replay.TopicName)
	require.Equal(t, "temporary", string(replay.Payload))
	// Leave the replay unacknowledged, so only expiry on the new owner
	// can release this packet's charge.
	require.Positive(t, usageOf(t, store, alpha).QueuedBytes)
	require.Eventually(t, func() bool { return usageOf(t, store, alpha) == (StorageUsage{}) }, 7*time.Second, tick)
	pub.publishRetained("fresh", []byte("available"))
	require.EqualValues(t, 1, usageOf(t, store, alpha).RetainedMessages)
}

func TestStorageLimitsHandshake(t *testing.T) {
	store := quotaStore(t)
	opts := testOptions("handshake")
	opts.StateStore = store
	n := newSharedNode(t, opts, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxQueuedBytes: 2048, MaxRetainedMessages: 1}})
	require.Eventually(t, func() bool { return n.cluster.NamespaceReady(alpha) }, waitFor, tick)
	pub, _ := n.connect(t, alpha, "publisher")
	send := func(id uint16, topic string) packets.Packet {
		pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2, Retain: true},
			ProtocolVersion: 5, TopicName: topic, PacketID: id, Payload: []byte("message")}
		var buf bytes.Buffer
		require.NoError(t, pk.PublishEncode(&buf))
		pub.write(buf.Bytes())
		return pub.expect(packets.Pubrec)
	}
	require.Zero(t, send(1, "first").ReasonCode)
	first := usageOf(t, store, alpha)
	require.Positive(t, first.QueuedBytes)
	require.EqualValues(t, 1, first.RetainedMessages)
	require.Equal(t, packets.ErrQuotaExceeded.Code, send(2, "excess").ReasonCode)
	require.Equal(t, first, usageOf(t, store, alpha))
	pub.write([]byte{0x62, 2, 0, 1})
	pub.expect(packets.Pubcomp)
	require.Eventually(t, func() bool { return usageOf(t, store, alpha).QueuedBytes == 0 }, waitFor, tick)
}

func TestStorageLimitsRefusedAlias(t *testing.T) {
	store := quotaStore(t)
	opts := testOptions("alias")
	opts.StateStore = store
	n := newSharedNode(t, opts, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxQueuedBytes: 3000}})
	require.Eventually(t, func() bool { return n.cluster.NamespaceReady(alpha) }, waitFor, tick)
	sub, _ := connectWith(t, n.node, "reader", connectOptions{user: alpha.ID, aliasMaximum: 10, persistent: true, expiry: 300})
	sub.subscribe("jobs", 1)
	ns := n.view(alpha).namespace
	// The first packet never reaches the wire. It cannot establish a
	// topic alias for the next copy, or consume any of its budget.
	require.NoError(t, ns.Publish("jobs", bytes.Repeat([]byte{'x'}, 3000), false, 1))
	require.Zero(t, usageOf(t, store, alpha).QueuedBytes)
	require.NoError(t, ns.Publish("jobs", []byte("ok"), false, 1))
	got := sub.expect(packets.Publish)
	require.Equal(t, "jobs", got.TopicName)
	require.Equal(t, "ok", string(got.Payload))
}

func TestStorageLimitsRecovery(t *testing.T) {
	store := quotaStore(t)
	dir := t.TempDir()
	limits := mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxRetainedMessages: 1, MaxRetainedBytes: 4096, MaxQueuedBytes: 4096}}
	start := func() (*sharedNode, func()) {
		o := testOptions("store-1")
		o.StateStore = store
		handle, err := OpenRaftStore(dir, &o, true)
		require.NoError(t, err)
		n := newSharedNode(t, o, limits)
		require.Eventually(t, func() bool { return n.cluster.CheckReady(context.Background()) == nil }, 10*time.Second, tick)
		return n, func() { n.close(); require.NoError(t, handle.Close()) }
	}
	n, stop := start()
	cl, _ := n.connect(t, alpha, "reader")
	cl.subscribe("queue", 1)
	require.NoError(t, cl.conn.Close())
	require.Eventually(t, func() bool {
		v := n.view(alpha)
		o, _ := v.sessionRegistry().owner("reader")
		cp, err := v.readCheckpoint(context.Background(), "reader", o)
		return err == nil && cp != nil && cp.State.Client.Disconnected > 0
	}, waitFor, tick)
	ns := n.view(alpha).namespace
	require.NoError(t, ns.Publish("queue", []byte("replay"), false, 1))
	require.NoError(t, ns.Publish("state", []byte("keep"), true, 0))
	before := usageOf(t, store, alpha)
	require.Positive(t, before.QueuedBytes)
	require.EqualValues(t, 1, before.RetainedMessages)
	require.NoError(t, n.cluster.raft.Snapshot().Error())
	stop()
	n, stop = start()
	defer stop()
	v := n.view(alpha)
	require.Equal(t, before, usageOf(t, store, alpha))
	require.NoError(t, v.namespace.Publish("excess", []byte("deny"), true, 0))
	_, ok := v.server.Topics.Retained.Get("excess")
	require.False(t, ok)
	require.Equal(t, before, usageOf(t, store, alpha))
	moved, present := n.connect(t, alpha, "reader")
	require.True(t, present)
	expectTenant(t, moved, "replay")
	require.NoError(t, moved.conn.Close())
	require.Eventually(t, func() bool { c, ok := v.server.Clients.Get("reader"); return ok && c.Closed() }, waitFor, tick)
	// A clean start discards the previous owner's charge, even when the
	// new connection is transient and will never have a durable snapshot.
	_, ack := connectWith(t, n.node, "reader", connectOptions{user: alpha.ID})
	require.False(t, ack.SessionPresent)
	require.Eventually(t, func() bool { return usageOf(t, store, alpha).QueuedBytes == 0 }, waitFor, tick)
	require.NoError(t, v.namespace.Publish("state", nil, true, 0))
	require.Equal(t, StorageUsage{}, usageOf(t, store, alpha))
}

func TestStorageLimitsAtomicLedger(t *testing.T) {
	store := quotaStore(t)
	ctx := context.Background()
	for _, s := range []mqtt.NamespaceScope{alpha, beta, {ID: alpha.ID, Generation: 2}} {
		for range 2 {
			ok, err := store.commit(ctx, s, "rstate", "0123", "retain", "data", 10, 10, 1)
			require.NoError(t, err)
			require.True(t, ok)
		}
		ok, err := store.commit(ctx, s, "rstate", "0124", "retain", "too big", 11, 10, 1)
		require.ErrorIs(t, err, ErrNamespaceQuota)
		require.False(t, ok)
		ok, err = store.commit(ctx, s, "rstate", "0125", "retain", "smaller", 5, 10, 1)
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = store.commit(ctx, s, "rstate", "0123", "expire", "deleted", 0, 10, 1)
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, StorageUsage{RetainedMessages: 1, RetainedBytes: 5}, usageOf(t, store, s))
	}
	ok, err := store.commit(ctx, alpha, "rstate", "0125", "expire", "deleted", 0, 10, 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, StorageUsage{}, usageOf(t, store, alpha))
	require.EqualValues(t, 5, usageOf(t, store, beta).RetainedBytes)
	require.EqualValues(t, 5, usageOf(t, store, mqtt.NamespaceScope{ID: alpha.ID, Generation: 2}).RetainedBytes)
}

func TestStorageLimitsOutage(t *testing.T) {
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewStateStore(client, "failure")
	require.NoError(t, err)
	o := testOptions("limits-1")
	o.StateStore = store
	n := newSharedNode(t, o, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxRetainedMessages: 1, MaxQueuedBytes: 8192}})
	require.Eventually(t, func() bool { return n.cluster.NamespaceReady(alpha) }, waitFor, tick)
	v := n.view(alpha)
	require.NoError(t, v.namespace.Publish("a", []byte("keep"), true, 0))
	cl, _ := connectWith(t, n.node, "reader", connectOptions{user: alpha.ID})
	cl.subscribe("jobs", 1)
	require.NoError(t, v.namespace.Publish("jobs", []byte("busy"), false, 1))
	expectTenant(t, cl, "busy")
	require.Positive(t, usageOf(t, store, alpha).QueuedBytes)
	db.SetError("ERR unavailable")
	require.NoError(t, v.namespace.Publish("a", []byte("no"), true, 0))
	pk, ok := v.server.Topics.Retained.Get("a")
	require.True(t, ok)
	require.Equal(t, "keep", string(pk.Payload))
	require.False(t, n.cluster.NamespaceReady(alpha))
	require.NoError(t, cl.conn.Close())
	require.Eventually(t, func() bool { _, pending := v.pendingReleases.Load("reader"); return pending }, waitFor, tick)
	db.SetError("")
	require.Eventually(t, func() bool { return n.cluster.NamespaceReady(alpha) && usageOf(t, store, alpha).QueuedBytes == 0 }, waitFor, tick)
	require.EqualValues(t, 1, usageOf(t, store, alpha).RetainedMessages)
}
