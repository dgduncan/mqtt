// SPDX-License-Identifier: MIT

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/require"

	mqtt "github.com/upperz-llc/mqtt/v3"
)

func testStateStore(t *testing.T) *StateStore {
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewStateStore(db, "test")
	require.NoError(t, err)
	return store
}

func TestNamespaceDurableRestart(t *testing.T) {
	store := testStateStore(t)
	dir := t.TempDir()
	start := func() (*sharedNode, func()) {
		o := testOptions("stable-node")
		o.StateStore = store
		handle, err := OpenRaftStore(dir, &o, true)
		require.NoError(t, err)
		closeDB := func() { require.NoError(t, handle.Close()) }
		n := newSharedNode(t, o, mqtt.NamespaceLimits{})
		require.Eventually(t, func() bool { return n.cluster.CheckReady(context.Background()) == nil }, 10*time.Second, tick)
		return n, closeDB
	}
	n, closeDB := start()
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		cl, _ := connectWith(t, n.node, "session", connectOptions{user: s.ID, persistent: true, expiry: 300, will: &packets.ConnectParams{
			WillTopic: "last", WillPayload: []byte(s.ID), WillProperties: packets.Properties{WillDelayInterval: 120},
		}})
		cl.subscribe("orders/#", 1)
		require.NoError(t, cl.conn.Close())
		require.Eventually(t, func() bool {
			v := n.view(s)
			current, _ := v.sessionRegistry().owner("session")
			cp, err := v.readCheckpoint(context.Background(), "session", current)
			return err == nil && cp != nil && cp.State.Client.Disconnected > 0
		}, waitFor, tick)
		ns := n.view(s).namespace
		require.NoError(t, ns.Publish("orders/1", []byte(s.ID), false, 1))
		require.NoError(t, ns.Publish("state", []byte(s.ID), true, 0))
	}
	require.NoError(t, n.cluster.raft.Snapshot().Error())
	n.close()
	closeDB()
	other := testOptions("wrong-node")
	_, err := OpenRaftStore(dir, &other, true)
	require.Error(t, err)
	n, closeDB = start()
	defer closeDB()
	defer n.close()
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		will, pending := n.view(s).server.DelayedWill("session")
		require.True(t, pending)
		require.Equal(t, s.ID, string(will.Payload))
		cl, resumed := n.connect(t, s, "session")
		require.True(t, resumed)
		pk, ok := cl.receive(waitFor)
		require.True(t, ok)
		require.Equal(t, s.ID, string(pk.Payload))
		cl.write([]byte{0x40, 2, byte(pk.PacketID >> 8), byte(pk.PacketID)})
		cl.subscribe("state", 0)
		expectTenant(t, cl, s.ID)
	}
	require.NoError(t, n.cluster.DeleteNamespace(context.Background(), alpha))
	fields, err := store.db.HKeys(context.Background(), store.key(alpha)).Result()
	require.NoError(t, err)
	require.Equal(t, []string{"retired"}, fields)
	require.NoError(t, store.write(context.Background(), alpha, "ssession", "9999", struct{}{}))
	require.EqualValues(t, 1, store.db.HLen(context.Background(), store.key(alpha)).Val())
	require.Positive(t, store.db.HLen(context.Background(), store.key(beta)).Val())
}

func TestNamespaceCheckpointValidation(t *testing.T) {
	store := testStateStore(t)
	v := &Cluster{scope: alpha, namespace: &mqtt.Namespace{}, opts: Options{StateStore: store}}
	cp := sessionCheckpoint{Owner: owner{Node: "n1", Epoch: 1}}
	cp.State.Scope = &beta
	cp.State.Client.ID = "abc"
	cp.State.Client.Principal = "usr"
	ctx := context.Background()
	require.NoError(t, store.write(ctx, alpha, "sabc", "1", cp))
	_, err := v.readCheckpoint(ctx, "abc", cp.Owner)
	require.ErrorIs(t, err, ErrMalformedFrame)
}

func TestDistributedNamespaceDepartedOwner(t *testing.T) {
	ns := sharedGroupWithStore(t, mqtt.NamespaceLimits{MaxClients: 1, MaxSessions: 2}, testStateStore(t))
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		cl, _ := ns[2].connect(t, s, "offline")
		cl.subscribe("jobs", 1)
		require.NoError(t, cl.conn.Close())
		require.Eventually(t, func() bool {
			v := ns[2].view(s)
			o, _ := v.sessionRegistry().owner("offline")
			cp, err := v.readCheckpoint(context.Background(), "offline", o)
			return err == nil && cp != nil && cp.State.Client.Disconnected > 0
		}, waitFor, tick)
	}
	// Leave without draining. Nobody reconnects until the surviving brokers
	// have restored both routes and queued a new publication in each scope.
	ns[2].close()
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		require.Eventually(t, func() bool {
			for _, n := range ns[:2] {
				v := n.view(s)
				if cl, ok := v.server.Clients.Get("offline"); ok && cl.Closed() && cl.State.Subscriptions.Len() == 1 {
					return true
				}
			}
			return false
		}, 12*time.Second, tick)
		var target int
		if _, ok := ns[1].view(s).server.Clients.Get("offline"); ok {
			target = 1
		}
		v := ns[target].view(s)
		require.NoError(t, v.namespace.Publish("jobs", []byte(s.ID), false, 1))
		moved, resumed := ns[1-target].connect(t, s, "offline")
		require.True(t, resumed)
		expectTenant(t, moved, s.ID)
	}
}

func TestNamespaceCheckpointRetry(t *testing.T) {
	backend := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: backend.Addr()})
	t.Cleanup(func() { _ = db.Close() })
	store, err := NewStateStore(db, "test")
	require.NoError(t, err)
	opts := testOptions("retry-0")
	opts.StateStore = store
	n := newSharedNode(t, opts, mqtt.NamespaceLimits{})
	ctx := context.Background()
	require.Eventually(t, func() bool { return n.cluster.CheckReady(ctx) == nil }, waitFor, tick)
	ns := n.view(alpha).namespace
	backend.SetError("ERR temporarily unavailable")
	// MQTT execution and durable checkpoint completion are distinct.
	require.NoError(t, ns.Publish("state", []byte("recover"), true, 0))
	require.False(t, n.cluster.NamespaceReady(alpha))
	require.True(t, n.cluster.NamespaceReady(beta))
	require.ErrorIs(t, n.cluster.CheckReady(ctx), ErrNamespaceUnavailable)
	require.Error(t, ns.Publish("blocked", []byte("x"), false, 0))
	backend.SetError("")
	require.Eventually(t, func() bool { return n.cluster.CheckReady(ctx) == nil }, waitFor, tick)
	require.True(t, db.HExists(ctx, store.key(alpha), "rstate").Val())
	require.False(t, db.HExists(ctx, store.key(beta), "rstate").Val())
}
