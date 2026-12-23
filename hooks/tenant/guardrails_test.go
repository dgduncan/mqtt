// SPDX-License-Identifier: MIT

package tenant

import (
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/stretchr/testify/require"
)

func TestGuardObservationAndEnforcement(t *testing.T) {
	for _, mode := range []GuardMode{Observe, Enforce} {
		now := time.Now()
		cfg := Guardrails{Mode: mode, ReportPerSecond: 100, SustainedPerSecond: 200, ConsecutiveSeconds: 3, ImmediatePerSecond: 1000, EventBuffer: 1}
		h, err := New(scope, Options{Guardrails: &cfg, PublishRatePerSecond: 50, Now: func() time.Time { return now }})
		require.NoError(t, err)
		cfg.Mode = Observe // callers cannot change the running policy by accident
		for sec := 0; sec < 3; sec++ {
			for i := 1; i <= 200; i++ {
				d := h.AdmitPacket("p", "id", packets.Publish, 19)
				if sec == 2 && i == 200 {
					require.Equal(t, ReasonSustained, d.Reason)
					if mode == Enforce {
						require.Equal(t, mqtt.Disconnect, d.Action)
					} else {
						require.Equal(t, mqtt.Allow, d.Action)
					}
				} else {
					require.Equal(t, mqtt.Allow, d.Action)
				}
				require.Equal(t, i <= 50, h.AllowPublish("id"))
			}
			now = now.Add(time.Second)
		}
		require.Equal(t, Attempts{600, 11400}, h.DeviceAttempts("p", "id"))
		require.Equal(t, Counters{}, h.Snapshot())
		stats := h.GuardStats()
		require.EqualValues(t, 450, stats.PublishRefusals.ClientRate)
		require.EqualValues(t, 600, stats.Attempts)
		require.EqualValues(t, 11400, stats.AttemptBytes)
		require.EqualValues(t, 3, stats.LostEvents)
		require.EqualValues(t, 3, stats.Decisions[ReasonHighRate])
		require.Equal(t, ReasonHighRate, (<-h.GuardEvents()).Decision.Reason)
		now = now.Add(time.Second)
		for range 200 {
			require.NotEqual(t, mqtt.Disconnect, h.AdmitPacket("p", "id", packets.Publish, 1).Action)
		}
	}
}

func TestGuardRollingWindow(t *testing.T) {
	now := time.Now()
	h, err := New(scope, Options{Guardrails: &Guardrails{Mode: Enforce, ImmediatePerSecond: 1000}, Now: func() time.Time { return now }})
	require.NoError(t, err)
	publish := func() mqtt.Admission { return h.AdmitPacket("p", "id", packets.Publish, 10) }
	require.Equal(t, mqtt.Allow, publish().Action)
	now = now.Add(900 * time.Millisecond)
	for range 998 {
		require.Equal(t, mqtt.Allow, publish().Action)
	}
	now = now.Add(100 * time.Millisecond)
	require.Equal(t, mqtt.Allow, publish().Action) // oldest is exactly one second old
	require.Equal(t, mqtt.Disconnect, publish().Action)
	require.Equal(t, ReasonFlood, publish().Reason)
	now = now.Add(time.Second)
	require.Equal(t, mqtt.Allow, publish().Action)
}

func TestGuardByteBudgets(t *testing.T) {
	now := time.Now()
	h, err := New(scope, Options{Members: 3, MemberIndex: 1, Guardrails: &Guardrails{
		Mode: Enforce, ClientBytes: Rate{10, 20}, TenantBytes: Rate{60, 91},
	}, Now: func() time.Time { return now }})
	require.NoError(t, err)
	pub := func(id string, n int) mqtt.Admission { return h.AdmitPacket("p", id, packets.Publish, n) }
	require.Equal(t, mqtt.Allow, pub("a", 20).Action)
	require.Equal(t, mqtt.Admission{Action: mqtt.Reject, Reason: ReasonClientBytes, RetryAfter: time.Second}, pub("a", 10))
	require.Equal(t, ReasonTenantBytes, pub("b", 5).Reason) // even denied bytes use tenant tokens
	require.Equal(t, Attempts{1, 5}, h.DeviceAttempts("p", "b"))
	now = now.Add(500 * time.Millisecond)
	require.Equal(t, mqtt.Allow, pub("a", 5).Action)
	require.EqualValues(t, 40, h.GuardStats().AttemptBytes)
	require.Equal(t, Counters{}, h.Snapshot())
}

func TestGuardFleetAndChurn(t *testing.T) {
	now := time.Now()
	h, err := New(scope, Options{Guardrails: &Guardrails{
		Mode: Enforce, TenantConnects: Rate{20, 100}, ClientConnects: Rate{0.5, 5}, SubscriptionChanges: Rate{1, 2}, MaxDevices: 100,
	}, Now: func() time.Time { return now }})
	require.NoError(t, err)
	for i := range 100 {
		require.Equal(t, mqtt.Allow, h.AdmitConnect("shared", fmt.Sprint(i)).Action)
	}
	require.Equal(t, ReasonTenantConnects, h.AdmitConnect("shared", "0").Reason)
	now = now.Add(time.Second)
	require.Equal(t, ReasonCapacity, h.AdmitConnect("shared", "new").Reason)
	for range 4 {
		require.Equal(t, mqtt.Allow, h.AdmitConnect("shared", "0").Action)
	}
	require.Equal(t, ReasonClientConnects, h.AdmitConnect("shared", "0").Reason)
	require.Equal(t, mqtt.Allow, h.AdmitPacket("shared", "0", packets.Subscribe, 20).Action)
	require.Equal(t, mqtt.Allow, h.AdmitPacket("shared", "0", packets.Unsubscribe, 20).Action)
	require.Equal(t, mqtt.Disconnect, h.AdmitPacket("shared", "0", packets.Subscribe, 20).Action)
	now = now.Add(10 * time.Second)
	require.Equal(t, mqtt.Allow, h.AdmitConnect("shared", "new").Action)
	require.Len(t, h.guard.devices, 1)
}

func TestSharedCooldown(t *testing.T) {
	l, db := newLedger(t)
	now := time.Now().UTC().Truncate(time.Second)
	db.SetTime(now)
	cfg := Guardrails{Mode: Enforce, ImmediatePerSecond: 1, Cooldowns: []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute}, ResetAfter: 30 * time.Minute}
	member := func(s mqtt.NamespaceScope) *Hook {
		h, err := New(s, Options{Guardrails: &cfg, Ledger: l})
		require.NoError(t, err)
		return h
	}
	a, b := member(scope), member(scope)
	d := a.AdmitPacket("p", "id", packets.Publish, 3)
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() { []*Hook{a, b}[i%2].OnGuardDisconnect("p", "id", d) })
	}
	wg.Wait()
	restarted := member(scope)
	require.Equal(t, mqtt.Allow, b.AdmitConnect("p", "other").Action)
	require.Equal(t, mqtt.Allow, b.AdmitConnect("other", "id").Action)
	require.Equal(t, mqtt.Allow, member(mqtt.NamespaceScope{ID: scope.ID, Generation: scope.Generation + 1}).AdmitConnect("p", "id").Action)
	require.Equal(t, mqtt.Allow, member(mqtt.NamespaceScope{ID: "b", Generation: scope.Generation}).AdmitConnect("p", "id").Action)
	for range 12 {
		wg.Go(func() {
			x := restarted.AdmitConnect("p", "id")
			if x.Action != mqtt.Reject || x.RetryAfter != 5*time.Second {
				t.Errorf("reconnect %+v", x)
			}
		})
	}
	wg.Wait()
	for i, wait := range cfg.Cooldowns {
		if i != 0 {
			b.OnGuardDisconnect("p", "id", d)
		}
		require.Equal(t, wait, restarted.AdmitConnect("p", "id").RetryAfter)
		now = now.Add(wait)
		db.SetTime(now)
		require.Equal(t, mqtt.Allow, restarted.AdmitConnect("p", "id").Action)
	}
	a.OnGuardDisconnect("p", "id", d)
	require.Equal(t, 5*time.Second, b.AdmitConnect("p", "id").RetryAfter)
	db.FastForward(cfg.ResetAfter)
	require.Empty(t, db.Keys())
}

func TestGuardSharedLimitNeverStrikes(t *testing.T) {
	l, db := newLedger(t)
	cfg := Guardrails{Mode: Enforce, TenantBytes: Rate{1, 1}, Cooldowns: []time.Duration{time.Second}, ResetAfter: time.Minute, MaxDevices: 1}
	h, err := New(scope, Options{Guardrails: &cfg, Ledger: l, Allowance: &Allowance{PeriodStart: month(time.Now())}})
	require.NoError(t, err)
	require.False(t, h.AllowPublish("client"))
	require.EqualValues(t, 1, h.GuardStats().PublishRefusals.Allowance)
	d := h.AdmitPacket("p", "client", packets.Publish, 3)
	require.Equal(t, ReasonTenantBytes, d.Reason)
	h.OnGuardDisconnect("p", "client", d)
	require.Empty(t, db.Keys())
	require.Equal(t, mqtt.Allow, h.AdmitConnect("p", "client").Action)
	penalty := mqtt.Admission{Action: mqtt.Disconnect, Reason: ReasonFlood}
	h.OnGuardDisconnect("p", "client", penalty)
	h.OnGuardDisconnect("p", "other", penalty)
	require.EqualValues(t, 1, h.GuardStats().Decisions[ReasonCapacity])
	require.Equal(t, ReasonCooldown, h.AdmitConnect("p", "client").Reason)
	db.Close()
	require.Equal(t, ReasonStore, h.AdmitConnect("p", "other").Reason)
	h.OnGuardDisconnect("p", "other", penalty)
	require.EqualValues(t, 2, h.GuardStats().Decisions[ReasonStore])
	cfg.Mode = Observe
	h, err = New(scope, Options{Guardrails: &cfg, Ledger: l})
	require.NoError(t, err)
	require.Equal(t, mqtt.Admission{}, h.AdmitConnect("p", "client"))
}

func TestGuardInvalidOptions(t *testing.T) {
	for _, cfg := range []Guardrails{
		{Mode: 2}, {ImmediatePerSecond: -1}, {ConsecutiveSeconds: 1}, {MaxDevices: -1}, {EventBuffer: -1},
		{ClientBytes: Rate{0, 1}}, {TenantBytes: Rate{1, 1}}, {SubscriptionChanges: Rate{-1, 1}},
		{Cooldowns: []time.Duration{time.Second}, ResetAfter: time.Minute},
	} {
		_, err := New(scope, Options{Guardrails: &cfg, Members: 2})
		require.ErrorIs(t, err, ErrInvalidOptions)
	}
}

func TestDeliveryReservation(t *testing.T) {
	now := time.Now()
	for _, mode := range []GuardMode{Enforce, Observe} {
		for i := range 3 {
			h, err := New(scope, Options{MemberIndex: i, Members: 3, Now: func() time.Time { return now },
				Guardrails: &Guardrails{Mode: mode, TenantDeliveryBytes: Rate{300, 300}, MaxDeliveryWait: time.Second}})
			require.NoError(t, err)
			require.Equal(t, mqtt.Admission{}, h.AdmitDelivery("p", "1", 100))
			for _, delay := range []time.Duration{time.Second / 2, time.Second} {
				d := h.AdmitDelivery("p", "2", 50)
				require.Equal(t, mqtt.Allow, d.Action)
				if mode == Enforce {
					require.Equal(t, delay, d.RetryAfter)
				} else {
					require.Zero(t, d.RetryAfter)
				}
			}
			d := h.AdmitDelivery("p", "3", 10)
			if mode == Enforce {
				require.Equal(t, mqtt.Disconnect, d.Action)
			} else {
				require.Equal(t, mqtt.Allow, d.Action)
			}
			require.EqualValues(t, 3, h.GuardStats().Decisions[ReasonDelivery])
			require.Zero(t, h.Snapshot().BytesOut)
			now = now.Add(2 * time.Second)
			require.Equal(t, mqtt.Admission{}, h.AdmitDelivery("p", "1", 100))
		}
	}
}

func TestGuardLegacyWire(t *testing.T) {
	var ns *mqtt.Namespace
	srv := mqtt.New(&mqtt.Options{AuthenticateNamespace: func(_ *mqtt.Client, _ packets.Packet) (mqtt.NamespaceIdentity, error) {
		return mqtt.NamespaceIdentity{Namespace: ns, Principal: "device"}, nil
	}})
	defer srv.Close()
	var h *Hook
	var err error
	ns, h, err = Register(srv, scope, func(mqtt.NamespaceIdentity, string, string, bool) bool { return true }, mqtt.NamespaceLimits{},
		Options{Guardrails: &Guardrails{Mode: Enforce, ClientBytes: Rate{1, 1}, ClientConnects: Rate{0.01, 1}}})
	require.NoError(t, err)
	wire := mqtt.New(&mqtt.Options{})
	defer wire.Close()
	dial := func(want byte) *mqtt.Client {
		conn, peer := net.Pipe()
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
		go func() { _ = srv.EstablishConnection("tcp", peer) }()
		cl := wire.NewClient(conn, "test", "id", false)
		cl.Properties.ProtocolVersion = 4
		require.NoError(t, cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect},
			Connect: packets.ConnectParams{ProtocolName: []byte("MQTT"), ClientIdentifier: "id", Clean: true, Keepalive: 30}}))
		var head packets.FixedHeader
		require.NoError(t, cl.ReadFixedHeader(&head))
		ack, err := cl.ReadPacket(&head)
		require.NoError(t, err)
		require.Equal(t, want, ack.ReasonCode)
		return cl
	}
	cl := dial(0)
	dial(packets.Err3ServerUnavailable.Code)
	for qos := byte(0); qos <= 1; qos++ {
		require.NoError(t, cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos}, PacketID: uint16(qos), TopicName: "t"}))
	}
	require.ErrorIs(t, cl.ReadFixedHeader(new(packets.FixedHeader)), io.EOF)
	require.EqualValues(t, 2, h.GuardStats().Attempts)
	require.EqualValues(t, 2, h.Snapshot().Rejected)
	require.Zero(t, h.Snapshot().PublishIn)
}
