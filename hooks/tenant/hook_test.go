// SPDX-License-Identifier: MIT

package tenant

import (
	"context"
	"errors"
	"github.com/upperz-llc/mqtt/v3/packets"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/require"
)

var scope = mqtt.NamespaceScope{ID: "team:/#1", Generation: 9}

func newLedger(t *testing.T) (*Ledger, *miniredis.Miniredis) {
	t.Helper()
	srv := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { _ = db.Close() })
	l, err := NewLedger(db, "test")
	require.NoError(t, err)
	return l, srv
}

func TestMeterBoundary(t *testing.T) {
	now := time.Date(2026, 12, 31, 23, 59, 59, 0, time.UTC)
	dec := month(now)
	h, err := New(scope, Options{Now: func() time.Time { return now }})
	require.NoError(t, err)
	h.OnConnection(true)
	h.OnConnection(true)
	h.OnIngress(130)
	now = now.Add(300 * time.Millisecond)
	require.Zero(t, h.Snapshot().ConnSeconds)
	now = now.Add(1300 * time.Millisecond)
	h.OnConnection(false)
	h.OnDelivery(9)
	h.OnDrop()
	h.OnQuotaExceeded()
	now = now.Add(800 * time.Millisecond)
	h.OnConnection(false)
	last, live := h.Activity()
	require.Equal(t, now, last)
	require.Zero(t, live)
	total, d := h.TakeUsage()
	require.Equal(t, Counters{PublishIn: 1, BytesIn: 130, ConnSeconds: 2}, d[dec])
	require.Equal(t, Counters{PublishOut: 1, BytesOut: 9, Dropped: 1, Rejected: 1, ConnSeconds: 2}, d[month(now)])
	require.Equal(t, d[dec].plus(d[month(now)]), total)
	again, d := h.TakeUsage()
	require.Equal(t, total, again)
	require.Empty(t, d)
}

func TestRates(t *testing.T) {
	now := time.Now()
	for i, share := range []int{167, 167, 166} {
		h, err := New(scope, Options{Members: 3, MemberIndex: i, TenantPublishRatePerSecond: 500, PublishRatePerSecond: 50, Now: func() time.Time { return now }})
		require.NoError(t, err)
		for range 50 {
			require.True(t, h.AllowPublish("same"))
		}
		require.False(t, h.AllowPublish("same"))
		for n := 50; n < share; n++ {
			require.True(t, h.AllowPublish(string(rune(n))))
		}
		require.False(t, h.AllowPublish("another"))
		now = now.Add(time.Second)
		require.True(t, h.AllowPublish("same"))
	}
	for _, opts := range []Options{{Members: 2, MemberIndex: 2}, {PublishRatePerSecond: -1}, {Members: 2, Allowance: &Allowance{PeriodStart: month(now)}}} {
		_, err := New(scope, opts)
		require.ErrorIs(t, err, ErrInvalidOptions)
	}
}

func TestMonthlyLedger(t *testing.T) {
	l, srv := newLedger(t)
	ctx := context.Background()
	now := time.Date(2026, 9, 30, 23, 59, 0, 0, time.UTC)
	a := Allowance{PeriodStart: month(now), Revision: 1, BytesOutLimit: 100}
	create := func(index int, s mqtt.NamespaceScope) *Hook {
		h, err := New(s, Options{Members: 2, MemberIndex: index, Now: func() time.Time { return now }, Ledger: l, MaxSyncAge: time.Second, Allowance: &a})
		require.NoError(t, err)
		require.True(t, h.Held())
		_, err = h.Sync(ctx)
		require.NoError(t, err)
		return h
	}
	x, y := create(0, scope), create(1, scope)
	require.False(t, x.Held())
	x.OnDelivery(65)
	x.OnIngress(10)
	x.TakeUsage() // the host journal has an independent cursor
	y.OnDelivery(35)
	_, err := x.Sync(ctx)
	require.NoError(t, err)
	totals, err := y.Sync(ctx)
	require.NoError(t, err)
	require.Equal(t, Counters{PublishIn: 1, PublishOut: 2, BytesIn: 10, BytesOut: 100}, totals)
	require.True(t, y.Held())
	require.False(t, x.Held())
	again, err := x.Sync(ctx)
	require.NoError(t, err)
	require.Equal(t, totals, again)
	require.False(t, x.AllowPublish("device"))
	require.True(t, create(0, scope).Held()) // restart sees prior usage
	for _, other := range []mqtt.NamespaceScope{{ID: scope.ID, Generation: 10}, {ID: "other", Generation: 9}} {
		require.False(t, create(0, other).Held())
	}
	require.NoError(t, x.SetAllowance(a))
	a.BytesOutLimit = 101
	require.ErrorIs(t, x.SetAllowance(a), ErrStaleAllowance)
	a.Revision++
	require.NoError(t, x.SetAllowance(a))
	require.False(t, x.Held())
	now = now.Add(2 * time.Second)
	srv.SetError("ERR offline")
	_, err = x.Sync(ctx)
	require.Error(t, err)
	require.True(t, x.Held())
	srv.SetError("")
	_, err = x.Sync(ctx)
	require.NoError(t, err)
	require.False(t, x.Held())
	now = now.Add(time.Minute)
	require.True(t, x.Held())
	require.ErrorIs(t, x.SetAllowance(a), ErrStaleAllowance)
	a.PeriodStart = month(now)
	a.Revision = 0
	require.NoError(t, x.SetAllowance(a))
	empty, err := x.Sync(ctx)
	require.NoError(t, err)
	require.Zero(t, empty)
	require.False(t, x.Held())
}

func TestRetryImmutableBatch(t *testing.T) {
	l, srv := newLedger(t)
	h, err := New(scope, Options{Ledger: l})
	require.NoError(t, err)
	ctx := context.Background()
	h.OnIngress(30)
	srv.SetError("ERR offline")
	_, err = h.Sync(ctx)
	require.Error(t, err)
	require.NotNil(t, h.pending)
	first := *h.pending
	srv.SetError("")
	// Simulate a successful write with a lost reply, followed by new traffic.
	_, err = l.apply(ctx, scope, h.run, first)
	require.NoError(t, err)
	h.OnIngress(12)
	sum, err := h.Sync(ctx)
	require.NoError(t, err)
	require.Equal(t, Counters{PublishIn: 2, BytesIn: 42}, sum)
	old, err := l.apply(ctx, scope, h.run, first)
	require.NoError(t, err)
	require.Equal(t, sum, old)
}

func TestConcurrentSync(t *testing.T) {
	l, _ := newLedger(t)
	h, err := New(scope, Options{Ledger: l})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				h.OnDelivery(4)
				if i%50 == 0 {
					_, err := h.Sync(context.Background())
					if err != nil {
						t.Error(err)
					}
				}
			}
		}()
	}
	wg.Wait()
	group, err := h.Sync(context.Background())
	require.NoError(t, err)
	require.Equal(t, Counters{PublishOut: 800, BytesOut: 3200}, group)
}

func TestLegacyPublishRefusal(t *testing.T) {
	var ns *mqtt.Namespace
	s := mqtt.New(&mqtt.Options{AuthenticateNamespace: func(_ *mqtt.Client, _ packets.Packet) (mqtt.NamespaceIdentity, error) {
		return mqtt.NamespaceIdentity{Namespace: ns, Principal: "test"}, nil
	}})
	defer s.Close()
	var h *Hook
	var err error
	ns, h, err = Register(s, scope, func(mqtt.NamespaceIdentity, string, string, bool) bool { return true }, mqtt.NamespaceLimits{},
		Options{Allowance: &Allowance{PeriodStart: month(time.Now())}})
	require.NoError(t, err)
	wire := mqtt.New(&mqtt.Options{})
	defer wire.Close()
	client, server := net.Pipe()
	defer client.Close()
	require.NoError(t, client.SetDeadline(time.Now().Add(5*time.Second)))
	ch := make(chan error, 1)
	go func() { ch <- s.EstablishConnection("tcp", server) }()
	cl := wire.NewClient(client, "test", "same", false)
	cl.Properties.ProtocolVersion = 4
	require.NoError(t, cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect},
		Connect: packets.ConnectParams{ProtocolName: []byte("MQTT"), ClientIdentifier: "same", Clean: true, Keepalive: 30}}))
	var head packets.FixedHeader
	require.NoError(t, cl.ReadFixedHeader(&head))
	ack, err := cl.ReadPacket(&head)
	require.NoError(t, err)
	require.Equal(t, packets.CodeSuccess.Code, ack.ReasonCode)
	require.NoError(t, cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: 1, TopicName: "t"}))
	// No PUBACK can honestly represent this refusal in MQTT 3.1.1.
	err = cl.ReadFixedHeader(&head)
	require.Error(t, err)
	var timeout net.Error
	if errors.As(err, &timeout) {
		require.False(t, timeout.Timeout())
	}
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("refused connection stayed open")
	}
	require.Equal(t, Counters{Rejected: 1}, h.Snapshot())
	_, connected := h.Activity()
	require.Zero(t, connected)
}
