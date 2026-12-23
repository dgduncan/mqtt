// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

var alpha = mqtt.NamespaceScope{ID: "a/:#1", Generation: 1}
var beta = mqtt.NamespaceScope{ID: "b", Generation: 1}

type sharedNode struct {
	*node
	credentials sync.Map
}

func (n *sharedNode) addTenant(t *testing.T, s mqtt.NamespaceScope, limits mqtt.NamespaceLimits) {
	ns, err := n.server.RegisterNamespaceScope(s, func(i mqtt.NamespaceIdentity, id, topic string, write bool) bool {
		return i.Principal == s.ID && i.Namespace.Scope() == s
	}, limits)
	require.NoError(t, err)
	n.credentials.Store(s.ID, ns)
}

func newSharedNode(t *testing.T, opts Options, limits mqtt.NamespaceLimits) *sharedNode {
	t.Helper()
	return startSharedNode(t, opts, limits, false)
}

func startSharedNode(t *testing.T, opts Options, limits mqtt.NamespaceLimits, waiting bool) *sharedNode {
	t.Helper()
	n := &sharedNode{node: &node{}}
	n.server = mqtt.New(&mqtt.Options{Logger: testLogger, InlineClient: true, AuthenticateNamespace: func(_ *mqtt.Client, pk packets.Packet) (mqtt.NamespaceIdentity, error) {
		user := string(pk.Connect.Username)
		ns, ok := n.credentials.Load(user)
		if !ok || string(pk.Connect.Password) != "secret-"+user {
			return mqtt.NamespaceIdentity{}, errors.New("denied")
		}
		return mqtt.NamespaceIdentity{Namespace: ns.(*mqtt.Namespace), Principal: user}, nil
	}})
	n.addTenant(t, alpha, limits)
	c, err := New(n.server, opts)
	require.NoError(t, err)
	n.cluster = c
	require.NoError(t, n.server.AddHook(c, nil))
	n.addTenant(t, beta, mqtt.NamespaceLimits{})
	if waiting {
		// Pause here to model a peer discovered before its own join completes.
		c.started.Store(true)
		require.NoError(t, c.startServices())
	} else {
		require.NoError(t, c.Start())
	}
	require.NoError(t, n.server.Serve())
	t.Cleanup(n.close)
	return n
}

func sharedGroup(t *testing.T, limits mqtt.NamespaceLimits) []*sharedNode {
	t.Helper()
	return sharedGroupWithStore(t, limits, nil)
}

func sharedGroupWithStore(t *testing.T, limits mqtt.NamespaceLimits, store *StateStore) []*sharedNode {
	opts := testOptions("n1")
	opts.StateStore = store
	first := newSharedNode(t, opts, limits)
	nodes := []*sharedNode{first}
	for _, name := range []string{"n2", "n3"} {
		opts := testOptions(name, first.cluster.Addr())
		opts.StateStore = store
		nodes = append(nodes, newSharedNode(t, opts, limits))
	}
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if raftVoters(n.node) != 3 || len(n.cluster.Members()) != 3 || n.cluster.CheckReady(context.Background()) != nil {
				return false
			}
		}
		return true
	}, 20*time.Second, tick)
	return nodes
}

func (n *sharedNode) connect(t *testing.T, s mqtt.NamespaceScope, id string) (*client, bool) {
	t.Helper()
	cl, ack := connectWith(t, n.node, id, connectOptions{user: s.ID, persistent: true, expiry: 300})
	return cl, ack.SessionPresent
}

func (n *sharedNode) view(s mqtt.NamespaceScope) *Cluster { return n.cluster.partition(s) }

func expectTenant(t *testing.T, c *client, payload string) {
	t.Helper()
	pk, ok := c.read(waitFor)
	require.True(t, ok)
	require.Equal(t, packets.Publish, pk.FixedHeader.Type)
	require.Equal(t, payload, string(pk.Payload))
}

func TestDistributedNamespace(t *testing.T) {
	ns := sharedGroup(t, mqtt.NamespaceLimits{})
	a, _ := ns[0].connect(t, alpha, "device")
	b, _ := ns[0].connect(t, beta, "device")
	for _, cl := range []*client{a, b} {
		cl.subscribe("orders/#", 1)
		cl.subscribe("$share/team/jobs/+", 0)
	}
	pa, _ := ns[2].connect(t, alpha, "pub")
	pb, _ := ns[2].connect(t, beta, "pub")
	require.Eventually(t, func() bool {
		for _, s := range []mqtt.NamespaceScope{alpha, beta} {
			if len(ns[2].view(s).remote.filters("n1")) != 2 {
				return false
			}
		}
		return true
	}, waitFor, tick)
	for _, topic := range []string{"orders/1", "jobs/1"} {
		pa.publish(topic, []byte("A"), 1)
		expectTenant(t, a, "A")
		pb.publish(topic, []byte("B"), 1)
		expectTenant(t, b, "B")
	}
	pa.publishRetained("state", []byte("A"))
	pb.publishRetained("state", []byte("B"))
	require.Eventually(t, func() bool {
		for _, n := range ns {
			x, ok := n.view(alpha).server.Topics.Retained.Get("state")
			y, ok2 := n.view(beta).server.Topics.Retained.Get("state")
			if !ok || !ok2 || string(x.Payload) != "A" || string(y.Payload) != "B" {
				return false
			}
		}
		return true
	}, waitFor, tick)
	pa.publishRetained("state", nil)
	require.Eventually(t, func() bool {
		_, ok := ns[1].view(alpha).server.Topics.Retained.Get("state")
		return !ok
	}, waitFor, tick)
	br, _ := ns[1].connect(t, beta, "reader")
	br.subscribe("state", 0)
	expectTenant(t, br, "B")
	_ = a.conn.Close()
	require.Eventually(t, func() bool {
		cl, ok := ns[0].view(alpha).server.Clients.Get("device")
		return ok && cl.Closed()
	}, waitFor, tick)
	pa.publish("orders/1", []byte("queued"), 1)
	require.Eventually(t, func() bool {
		cl, _ := ns[0].view(alpha).server.Clients.Get("device")
		return cl.State.Inflight.Len() == 2
	}, waitFor, tick)
	moved, resumed := ns[1].connect(t, alpha, "device")
	require.True(t, resumed)
	expectTenant(t, moved, "A")
	expectTenant(t, moved, "queued")
	pb.publish("orders/1", []byte("B still here"), 1)
	expectTenant(t, b, "B still here")
	require.Eventually(t, func() bool {
		for _, n := range ns {
			x, _ := n.view(alpha).sessionRegistry().owner("device")
			y, _ := n.view(beta).sessionRegistry().owner("device")
			if x.Node != "n2" || y.Node != "n1" {
				return false
			}
		}
		return true
	}, waitFor, tick)
}

func TestDistributedNamespaceLimitsAndRetirement(t *testing.T) {
	ns := sharedGroup(t, mqtt.NamespaceLimits{MaxClients: 1, MaxSessions: 2})
	a, _ := ns[0].connect(t, alpha, "first")
	b, _ := ns[1].connect(t, beta, "first")
	b.subscribe("#", 0)
	_, ack, err := dial(t, ns[2].node, "second", connectOptions{user: alpha.ID})
	require.NoError(t, err)
	require.Equal(t, packets.ErrQuotaExceeded.Code, ack.ReasonCode)
	_ = a.conn.Close()
	require.Eventually(t, func() bool {
		f := ns[2].cluster.tenants
		f.mu.RLock()
		defer f.mu.RUnlock()
		return len(f.state[alpha.ID].online) == 0
	}, waitFor, tick)
	a2, _ := ns[1].connect(t, alpha, "second")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, ns[2].cluster.SetNamespaceSuspended(ctx, alpha, true))
	_, stillOpen := a2.read(time.Second)
	require.False(t, stillOpen)
	_, ack, err = dial(t, ns[1].node, "first", connectOptions{user: alpha.ID})
	require.NoError(t, err)
	require.Equal(t, packets.ErrServerUnavailable.Code, ack.ReasonCode)
	require.Eventually(t, func() bool { return !ns[0].cluster.NamespaceReady(alpha) }, waitFor, tick)
	require.NoError(t, ns[1].cluster.SetNamespaceSuspended(ctx, alpha, false))
	require.Eventually(t, func() bool { return ns[0].cluster.NamespaceReady(alpha) }, waitFor, tick)
	_, ack, err = dial(t, ns[0].node, "third", connectOptions{user: alpha.ID})
	require.NoError(t, err)
	require.Equal(t, packets.ErrQuotaExceeded.Code, ack.ReasonCode)
	old := ns[0].view(alpha)
	stale := old.wrapFrame(encodeFrame(frameRouteAdd, []byte("#")))
	require.NoError(t, ns[2].cluster.DeleteNamespace(ctx, alpha))
	require.NoError(t, ns[2].cluster.DeleteNamespace(ctx, alpha))
	next := mqtt.NamespaceScope{ID: alpha.ID, Generation: 2}
	for _, n := range ns {
		require.Eventually(t, func() bool { return n.view(alpha) == nil }, waitFor, tick)
		n.addTenant(t, next, mqtt.NamespaceLimits{})
	}
	require.Eventually(t, func() bool { return ns[2].cluster.NamespaceReady(next) }, waitFor, tick)
	_, _, _, err = ns[0].cluster.selectFrame(stale[0], stale[frameHeaderSize:])
	require.ErrorIs(t, err, ErrNamespaceUnavailable)
	_, resumed := ns[2].connect(t, next, "first")
	require.False(t, resumed)
	require.NoError(t, ns[1].view(beta).namespace.Publish("orders/1", []byte("B"), false, 0))
	expectTenant(t, b, "B")
}

func TestTenantRegistryRestore(t *testing.T) {
	f := newTenantFSM(nil)
	// The legacy claim tag cannot double as a namespace version even when
	// its ID, node length and node bytes resemble a valid scoped command.
	require.ErrorIs(t, f.Apply(&raft.Log{Index: 1, Data: encodeClaim(alpha.ID, string([]byte{cmdOpen, 0, 0}))}).(error), ErrMalformedFrame)
	var i uint64
	apply := func(s mqtt.NamespaceScope, cmd []byte) any {
		i++
		return f.Apply(&raft.Log{Index: i, Data: append(appendScope(nil, s), cmd...)})
	}
	open := binary.AppendUvarint([]byte{cmdOpen}, 1)
	open = binary.AppendUvarint(open, 2)
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		require.Equal(t, true, apply(s, open))
	}
	a := apply(alpha, encodeClaim("same", "n1")).(claimResult)
	b := apply(beta, encodeClaim("same", "n2")).(claimResult)
	require.Equal(t, false, apply(beta, encodeRelease("same", "n1", a.Epoch)))
	require.Equal(t, true, apply(beta, encodeConfirm("same", "n2", b.Epoch)))
	require.Equal(t, true, apply(alpha, []byte{cmdRetire}))
	snap, err := f.Snapshot()
	require.NoError(t, err)
	sink := new(testSink)
	require.NoError(t, snap.Persist(sink))
	f = newTenantFSM(nil)
	require.NoError(t, f.Restore(io.NopCloser(&sink.Buffer)))
	require.Equal(t, ErrNamespaceConflict, apply(alpha, open))
	require.Equal(t, ErrNamespaceUnavailable, apply(alpha, encodeClaim("same", "n2")))
	require.Equal(t, true, apply(beta, encodeConfirm("same", "n2", b.Epoch)))
	require.Error(t, f.Restore(io.NopCloser(bytes.NewBufferString(`{"owners":{}}`))))
	require.Equal(t, true, apply(beta, encodeConfirm("same", "n2", b.Epoch)))
}

func TestTenantQueueFairness(t *testing.T) {
	q := newTenantQueue(8, 4096)
	frame := func(s mqtt.NamespaceScope, x byte) []byte {
		return encodeFrame(frameTenant, append(appendScope(nil, s), framePublish, x))
	}
	for i := range 3 {
		ok, _ := q.push(frame(alpha, byte(i)))
		require.True(t, ok)
	}
	ok, room := q.push(frame(alpha, 4))
	require.False(t, ok)
	require.NotNil(t, room)
	ok, _ = q.push(frame(beta, 5))
	require.True(t, ok)
	require.Equal(t, [][]byte{frame(alpha, 0), frame(beta, 5), frame(alpha, 1), frame(alpha, 2)}, q.take())
	require.Zero(t, q.len())
	select {
	case <-room:
	default:
		t.Fatal("publishers were not woken after the queue drained")
	}
}

func TestTenantRejectsUnscopedFrames(t *testing.T) {
	c := &Cluster{clusterCore: &clusterCore{tenants: newTenantFSM(nil)}}
	for _, typ := range []byte{framePublish, frameClaimRequest, frameAdoptRequest, frameRetained, frameRoutes, frameTakeoverRequest, frameReleaseRequest} {
		_, _, _, err := c.selectFrame(typ, []byte("device"))
		require.ErrorIs(t, err, ErrMalformedFrame)
	}
	for _, msg := range [][]byte{nil, {tenantProtocol}, appendScope(nil, mqtt.NamespaceScope{ID: "a"}), appendScope(nil, alpha)} {
		_, _, _, err := c.selectFrame(frameTenant, msg)
		require.ErrorIs(t, err, ErrMalformedFrame)
	}
	_, _, _, err := c.selectFrame(frameTenant, append(appendScope(nil, beta), framePublish))
	require.ErrorIs(t, err, ErrNamespaceUnavailable)
}

func TestDistributedNamespaceDrain(t *testing.T) {
	ns := sharedGroup(t, mqtt.NamespaceLimits{})
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		cl, _ := ns[0].connect(t, s, "move")
		cl.subscribe("events", 1)
		require.NoError(t, cl.conn.Close())
		require.Eventually(t, func() bool {
			c, ok := ns[0].view(s).server.Clients.Get("move")
			return ok && c.Closed()
		}, waitFor, tick)
		require.NoError(t, ns[0].view(s).namespace.Publish("events", []byte(s.ID), false, 1))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := ns[0].cluster.Drain(ctx, DrainOptions{})
	require.NoError(t, err)
	require.Equal(t, 2, res.Migrated)
	require.Zero(t, res.Failed)
	for _, s := range []mqtt.NamespaceScope{alpha, beta} {
		cl, resumed := ns[2].connect(t, s, "move")
		require.True(t, resumed)
		expectTenant(t, cl, s.ID)
	}
}

func TestDistributedNamespaceSharedResync(t *testing.T) {
	ns := sharedGroup(t, mqtt.NamespaceLimits{})
	a, _ := ns[0].connect(t, alpha, "sub")
	b, _ := ns[0].connect(t, beta, "sub")
	for _, cl := range []*client{a, b} {
		cl.subscribe("$share/g/jobs/#", 0)
	}
	a.unsubscribe("$share/g/jobs/#")
	require.Eventually(t, func() bool {
		return len(ns[2].view(alpha).remote.filters("n1")) == 0 && len(ns[2].view(beta).remote.filters("n1")) == 1
	}, waitFor, tick)
	c := ns[0].cluster
	c.peersMu.RLock()
	p := c.peers["n3"]
	c.peersMu.RUnlock()
	old := c.Stats().LinkConnects
	p.resync()
	require.Eventually(t, func() bool { return c.Stats().LinkConnects > old && p.connected() }, waitFor, tick)
	require.NoError(t, ns[2].view(beta).namespace.Publish("jobs/1", []byte("only beta"), false, 1))
	expectTenant(t, b, "only beta")
	require.Empty(t, ns[2].view(alpha).remote.filters("n1"))
}

func TestDistributedNamespaceScopedDrain(t *testing.T) {
	ns := sharedGroup(t, mqtt.NamespaceLimits{})
	a, _ := connectWith(t, ns[0].node, "identical", connectOptions{user: alpha.ID, persistent: true, expiry: 300, will: &packets.ConnectParams{
		WillTopic: "events", WillPayload: []byte("alpha will"), WillProperties: packets.Properties{WillDelayInterval: 60},
	}})
	b, _ := ns[0].connect(t, beta, "identical")
	b.subscribe("events", 0)
	require.NoError(t, a.conn.Close())
	require.Eventually(t, func() bool { _, ok := ns[0].view(alpha).server.DelayedWill("identical"); return ok }, waitFor, tick)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := ns[0].cluster.DrainNamespace(ctx, alpha, DrainOptions{})
	require.NoError(t, err)
	require.Equal(t, 1, res.Migrated)
	require.False(t, ns[0].cluster.Draining())
	_, ack, err := dial(t, ns[0].node, "other", connectOptions{user: alpha.ID})
	require.NoError(t, err)
	require.Equal(t, packets.ErrUseAnotherServer.Code, ack.ReasonCode)
	found := 0
	for _, n := range ns[1:] {
		if pk, ok := n.view(alpha).server.DelayedWill("identical"); ok {
			require.Equal(t, "alpha will", string(pk.Payload))
			found++
		}
		_, ok := n.view(beta).server.DelayedWill("identical")
		require.False(t, ok)
	}
	require.Equal(t, 1, found)
	require.NoError(t, ns[0].view(beta).namespace.Publish("events", []byte("beta online"), false, 0))
	expectTenant(t, b, "beta online")
	require.NoError(t, ns[0].cluster.EndNamespaceDrain(alpha))
	_, resumed := ns[0].connect(t, alpha, "identical")
	require.True(t, resumed)
	for _, n := range ns {
		_, ok := n.view(alpha).server.DelayedWill("identical")
		require.False(t, ok)
	}
}

func TestDistributedNamespaceParallelBootstrap(t *testing.T) {
	peer := startSharedNode(t, testOptions("member-1"), mqtt.NamespaceLimits{}, true)
	opts := testOptions("member-0", peer.cluster.Addr())
	opts.Bootstrap = true
	db, err := OpenRaftStore(t.TempDir(), &opts, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	first := newSharedNode(t, opts, mqtt.NamespaceLimits{})
	require.Eventually(t, func() bool {
		return raftVoters(first.node) == 2 && peer.cluster.CheckReady(context.Background()) == nil
	}, 10*time.Second, tick)
	fresh, err := first.cluster.freshGroup()
	require.NoError(t, err)
	require.False(t, fresh)
}
