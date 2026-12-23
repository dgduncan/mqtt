// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/storage"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/require"
)

func TestIncrementalQueueRecords(t *testing.T) {
	ctx := context.Background()
	store := quotaStore(t)
	const id = "device:q:1"
	const limit = 1 << 20
	cp := sessionCheckpoint{Owner: owner{Node: "one", Epoch: 3}, State: sessionState{Scope: &alpha, Client: storage.Client{ID: id, Principal: "reader"}}}
	ok, err := store.saveQueue(ctx, alpha, cp, limit, "claim", false)
	require.NoError(t, err)
	require.True(t, ok)
	makeMsg := func(pid uint16) storage.Message {
		return storage.Message{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 2}, PacketID: pid, Client: id, TopicName: "jobs", Payload: []byte("task"), Created: 1}
	}
	put := func(m storage.Message) {
		t.Helper()
		for range 2 {
			ok, err := store.putPacket(ctx, alpha, 3, limit, &m, false, false)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
	del := func(pid uint16) {
		t.Helper()
		for range 2 {
			ok, err := store.removePacket(ctx, alpha, id, 3, pid)
			require.NoError(t, err)
			require.True(t, ok)
		}
	}
	check := func(expected ...storage.Message) {
		t.Helper()
		snapshot, err := store.loadQueue(ctx, alpha, id, 3)
		require.NoError(t, err)
		require.NotNil(t, snapshot)
		require.Equal(t, expected, snapshot.State.Inflight)
		var charge int64
		for i := range expected {
			charge += queuedBytes(&expected[i])
		}
		require.Equal(t, charge, usageOf(t, store, alpha).QueuedBytes)
		data, err := store.db.HGet(ctx, store.key(alpha), "s"+id).Bytes()
		require.NoError(t, err)
		require.NotContains(t, string(data), "inflight")
	}
	a, b, c, d := makeMsg(65534), makeMsg(65535), makeMsg(1), makeMsg(2)
	put(a)
	put(b)
	put(c)
	put(d)
	check(a, b, c, d)
	del(65535)
	check(a, c, d)
	c.FixedHeader = packets.FixedHeader{Type: packets.Pubrel, Qos: 1}
	c.Payload = nil
	c.TopicName = ""
	put(c)
	check(a, c, d)
	del(65534)
	del(2)
	check(c)
	put(b)
	check(c, b)
	del(1)
	del(65535)
	check()
	for _, field := range store.db.HKeys(ctx, store.key(alpha)).Val() {
		require.False(t, strings.HasPrefix(field, "q"), field)
	}

	// Reusing a packet ID after completion appends it at the tail.
	put(d)
	put(a)
	check(d, a)
	cp.Owner = owner{Node: "two", Epoch: 4}
	cp.State.Inflight = []storage.Message{d, a}
	ok, err = store.saveQueue(ctx, alpha, cp, limit, "claim", false)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = store.removePacket(ctx, alpha, id, 3, d.PacketID)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = store.putPacket(ctx, alpha, 3, limit, &b, false, false)
	require.NoError(t, err)
	require.False(t, ok)
	ok, err = store.runQueue(ctx, alpha, saveSession, "s"+id, fmt.Sprintf("%020d", 3), "release", limit, "")
	require.NoError(t, err)
	require.False(t, ok)
	got, err := store.loadQueue(ctx, alpha, id, 4)
	require.NoError(t, err)
	require.Equal(t, &cp, got)
	require.Equal(t, queuedBytes(&a)+queuedBytes(&d), usageOf(t, store, alpha).QueuedBytes)
	require.NoError(t, store.purge(ctx, alpha))
	ok, err = store.saveQueue(ctx, alpha, cp, limit, "claim", false)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, []string{"retired"}, store.db.HKeys(ctx, store.key(alpha)).Val())
}

func TestIncrementalQueueUpgrade(t *testing.T) {
	ctx := context.Background()
	store := quotaStore(t)
	const id = "reader"
	m := storage.Message{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: 7, Client: id, TopicName: "jobs", Payload: []byte("preserved")}
	cp := sessionCheckpoint{Owner: owner{Node: "one", Epoch: 1}, State: sessionState{Scope: &alpha, Client: storage.Client{ID: id, Principal: "reader"}, Inflight: []storage.Message{m}}}
	raw, err := json.Marshal(cp)
	require.NoError(t, err)
	// The previous format embedded all messages in the session checkpoint.
	key := store.key(alpha)
	require.NoError(t, store.db.HSet(ctx, key, "s"+id, raw, "vs"+id, fmt.Sprintf("%020d", 1), "bs"+id, queuedBytes(&m), ":queued", queuedBytes(&m)).Err())
	recovered, err := store.loadQueue(ctx, alpha, id, 1)
	require.NoError(t, err)
	require.Equal(t, &cp, recovered)
	ok, err := store.saveQueue(ctx, alpha, *recovered, 1<<20, "claim", false)
	require.NoError(t, err)
	require.True(t, ok)
	recovered, err = store.loadQueue(ctx, alpha, id, 1)
	require.NoError(t, err)
	require.Equal(t, &cp, recovered)
	require.Equal(t, queuedBytes(&m), usageOf(t, store, alpha).QueuedBytes)
	require.NotContains(t, store.db.HGet(ctx, key, "s"+id).Val(), "inflight")
	// A missing entry must fail recovery, not silently truncate the queue.
	require.EqualValues(t, 1, store.db.HDel(ctx, key, "qd7:s"+id).Val())
	_, err = store.loadQueue(ctx, alpha, id, 1)
	require.Error(t, err)
}

// Track wire arguments rather than measuring elapsed time in a unit test.
type queueWrites struct {
	mu  sync.Mutex
	ops map[string][]int
}

func (w *queueWrites) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	args := cmd.Args()
	if (cmd.Name() == "evalsha" || cmd.Name() == "eval") && len(args) >= 7 {
		op := fmt.Sprint(args[6])
		size := 0
		for _, arg := range args[7:] {
			size += len(fmt.Sprint(arg))
		}
		w.mu.Lock()
		w.ops[op] = append(w.ops[op], size)
		w.mu.Unlock()
	}
	return ctx, nil
}
func (*queueWrites) AfterProcess(context.Context, redis.Cmder) error { return nil }
func (*queueWrites) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (*queueWrites) AfterProcessPipeline(context.Context, []redis.Cmder) error { return nil }

func TestIncrementalQueuePressure(t *testing.T) {
	store := quotaStore(t)
	writes := &queueWrites{ops: map[string][]int{}}
	store.db.AddHook(writes)
	opts := testOptions("incremental")
	opts.StateStore = store
	n := newSharedNode(t, opts, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxQueuedBytes: 1 << 20}})
	require.Eventually(t, func() bool { return n.cluster.NamespaceReady(alpha) }, waitFor, tick)
	v := n.view(alpha)
	sub, _ := n.connect(t, alpha, "sub")
	sub.subscribe("jobs", 1)
	require.NoError(t, sub.conn.Close())
	require.Eventually(t, func() bool { cl, ok := v.server.Clients.Get("sub"); return ok && cl.Closed() }, waitFor, tick)
	payload := bytes.Repeat([]byte{7}, 64<<10)
	for range 7 {
		require.NoError(t, v.namespace.Publish("jobs", payload, false, 1))
	}
	used := usageOf(t, store, alpha).QueuedBytes
	require.Greater(t, used, int64(7*128<<10))
	for range 4 {
		require.NoError(t, v.namespace.Publish("jobs", payload, false, 1))
	}
	require.Equal(t, used, usageOf(t, store, alpha).QueuedBytes)
	// A smaller packet can still fit after a rejection.
	require.NoError(t, v.namespace.Publish("jobs", []byte("last"), false, 1))
	require.Greater(t, usageOf(t, store, alpha).QueuedBytes, used)
	cl, ok := v.server.Clients.Get("sub")
	require.True(t, ok)
	v.checkpoint(cl, false)
	reader, present := n.connect(t, alpha, "sub")
	require.True(t, present)
	var packetsToAck []uint16
	for i := range 8 {
		p := reader.expect(packets.Publish)
		if i < 7 {
			require.Equal(t, payload, p.Payload)
		} else {
			require.Equal(t, "last", string(p.Payload))
		}
		packetsToAck = append(packetsToAck, p.PacketID)
	}
	for _, pid := range packetsToAck {
		reader.write([]byte{0x40, 2, byte(pid >> 8), byte(pid)})
	}
	require.Eventually(t, func() bool { return usageOf(t, store, alpha).QueuedBytes == 0 }, waitFor, tick)
	writes.mu.Lock()
	defer writes.mu.Unlock()
	require.GreaterOrEqual(t, len(writes.ops["put"]), 9)
	require.GreaterOrEqual(t, len(writes.ops["probe"]), 4)
	require.GreaterOrEqual(t, len(writes.ops["remove"]), 8)
	require.NotEmpty(t, writes.ops["meta"])
	for op, bound := range map[string]int{"put": 96 << 10, "probe": 100, "remove": 100, "meta": 4096} {
		for _, size := range writes.ops[op] {
			require.Less(t, size, bound, "%s sent %d bytes", op, size)
		}
	}
}

func TestIncrementalQueueReplay(t *testing.T) {
	store := quotaStore(t)
	nodes := sharedGroupWithStore(t, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxQueuedBytes: 1 << 20}}, store)
	reader, _ := nodes[0].connect(t, alpha, "reader")
	reader.subscribe("jobs", 1)
	require.NoError(t, reader.conn.Close())
	v := nodes[0].view(alpha)
	require.Eventually(t, func() bool { cl, ok := v.server.Clients.Get("reader"); return ok && cl.Closed() }, waitFor, tick)
	for i := range 24 {
		require.NoError(t, v.namespace.Publish("jobs", []byte(fmt.Sprint(i)), false, 1))
	}
	// Read all replayed packets before writing ACKs on the synchronous pipe.
	take := func(n *sharedNode, skip map[int]bool) (*client, map[int]uint16) {
		t.Helper()
		cl, present := n.connect(t, alpha, "reader")
		require.True(t, present)
		ids := map[int]uint16{}
		for i := range 24 {
			if skip[i] {
				continue
			}
			pkt := cl.expect(packets.Publish)
			require.Equal(t, fmt.Sprint(i), string(pkt.Payload))
			ids[i] = pkt.PacketID
		}
		return cl, ids
	}
	ack := func(c *client, pid uint16) { c.write([]byte{0x40, 2, byte(pid >> 8), byte(pid)}) }
	moved, ids := take(nodes[1], nil)
	consumed := map[int]bool{23: true, 0: true, 5: true, 8: true, 18: true}
	for i := range consumed {
		ack(moved, ids[i])
	}
	moved.write([]byte{0xc0, 0})
	moved.expect(packets.Pingresp)
	require.NoError(t, moved.conn.Close())
	require.Eventually(t, func() bool {
		v := nodes[1].view(alpha)
		o, _ := v.sessionRegistry().owner("reader")
		cp, err := v.readCheckpoint(context.Background(), "reader", o)
		return err == nil && cp != nil && len(cp.State.Inflight) == 19 && cp.State.Client.Disconnected > 0
	}, waitFor, tick)
	last, ids := take(nodes[2], consumed)
	for _, pid := range ids {
		ack(last, pid)
	}
	last.write([]byte{0xc0, 0})
	last.expect(packets.Pingresp)
	require.Zero(t, usageOf(t, store, alpha).QueuedBytes)
}

func TestIncrementalQueueRepair(t *testing.T) {
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewStateStore(client, "repair")
	require.NoError(t, err)
	opts := testOptions("queue-repair")
	opts.StateStore = store
	n := newSharedNode(t, opts, mqtt.NamespaceLimits{Storage: mqtt.StorageLimits{MaxQueuedBytes: 16384}})
	require.Eventually(t, func() bool { return n.cluster.NamespaceReady(alpha) }, waitFor, tick)
	v := n.view(alpha)
	reader, _ := n.connect(t, alpha, "sub")
	reader.subscribe("jobs", 1)
	// net.Pipe is unbuffered: read each publish before sending the next. Otherwise
	// the server write loop can block writing the first packet while holding the
	// client lock, and the next Publish blocks in NextPacketID waiting for it.
	require.NoError(t, v.namespace.Publish("jobs", []byte("done"), false, 1))
	ack := reader.expect(packets.Publish)
	require.NoError(t, v.namespace.Publish("jobs", []byte("keep"), false, 1))
	second := reader.expect(packets.Publish)
	used := usageOf(t, store, alpha).QueuedBytes
	require.Positive(t, used)
	// A failed ACK write leaves the persisted charge conservative. Repair
	// must keep the other message and must not resurrect the completed one.
	db.SetError("ERR offline")
	reader.write([]byte{0x40, 2, byte(ack.PacketID >> 8), byte(ack.PacketID)})
	require.Eventually(t, func() bool { return v.storeFailed.Load() }, waitFor, tick)
	require.NoError(t, reader.conn.Close())
	db.SetError("")
	require.Eventually(t, func() bool {
		if !n.cluster.NamespaceReady(alpha) || usageOf(t, store, alpha).QueuedBytes != used/2 {
			return false
		}
		o, _ := v.sessionRegistry().owner("sub")
		cp, err := v.readCheckpoint(context.Background(), "sub", o)
		return err == nil && cp != nil && len(cp.State.Inflight) == 1 && cp.State.Inflight[0].PacketID == second.PacketID
	}, waitFor, tick)
	resumed, present := n.connect(t, alpha, "sub")
	require.True(t, present)
	expectTenant(t, resumed, "keep")
}
