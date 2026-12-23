// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/stretchr/testify/require"
)

// Run explicitly on an otherwise idle machine. The brokers use the real peer
// links. net.Pipe keeps client socket scheduling out of the measurements.
func TestTenantGuardPressure(t *testing.T) {
	if os.Getenv("MQTT_TEST_GUARD_PRESSURE") != "1" {
		t.Skip("set MQTT_TEST_GUARD_PRESSURE=1 to measure p99")
	}
	nodes := sharedGroup(t, mqtt.NamespaceLimits{})
	ledger := guardLedger(t)
	profile := func(mode tenant.GuardMode) tenant.Options {
		return tenant.Options{PublishRatePerSecond: 50, TenantPublishRatePerSecond: 500, Ledger: ledger, Guardrails: &tenant.Guardrails{
			Mode: mode, ReportPerSecond: 100, SustainedPerSecond: 200, ConsecutiveSeconds: 3, ImmediatePerSecond: 1000,
			ClientBytes: tenant.Rate{PerSecond: 2 << 20, Burst: 8 << 20}, TenantBytes: tenant.Rate{PerSecond: 10 << 20, Burst: 32 << 20},
			ClientConnects: tenant.Rate{PerSecond: 0.5, Burst: 5}, TenantConnects: tenant.Rate{PerSecond: 20, Burst: 100},
			Cooldowns: []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute}, ResetAfter: 30 * time.Minute,
		}}
	}
	const healthy = 9
	const samples = 480
	var pubs, subs [healthy]*client
	for i := range healthy {
		s := mqtt.NamespaceScope{ID: fmt.Sprintf("normal-%d", i), Generation: 1}
		guardTenant(t, nodes, s, profile(tenant.Enforce))
		src, dst := i%3, (i+1)%3
		pubs[i], _ = nodes[src].connect(t, s, "pub")
		subs[i], _ = nodes[dst].connect(t, s, "sub")
		subs[i].subscribe("events", 0)
		require.Eventually(t, func() bool { return len(nodes[src].view(s).remote.filters(nodes[dst].cluster.Name())) == 1 }, waitFor, tick)
		pubs[i].publish("events", []byte("warmup"), 0)
		expectTenant(t, subs[i], "warmup")
	}
	var baseline [healthy]time.Duration
	for _, phase := range []string{"alone", "observe", "enforce"} {
		// These QoS 0 subscribers otherwise send nothing after SUBSCRIBE.
		// Their 30-second keepalive applies even while receiving messages.
		for _, sub := range subs {
			sub.write([]byte{0xc0, 0})
			sub.expect(packets.Pingresp)
		}
		var hooks []*tenant.Hook
		var flood sync.WaitGroup
		done := make(chan struct{})
		if phase != "alone" {
			mode := tenant.Observe
			if phase == "enforce" {
				mode = tenant.Enforce
			}
			s := mqtt.NamespaceScope{ID: "noisy-" + phase, Generation: 1}
			hooks = guardTenant(t, nodes, s, profile(mode))
			c, _ := nodes[0].connect(t, s, "pub")
			flood.Go(func() { floodGuardTenant(t, nodes, s, c, done) })
		}
		var runs sync.WaitGroup
		var p99 [healthy]time.Duration
		for i := range healthy {
			runs.Go(func() {
				time.Sleep(time.Duration(i) * 2 * time.Millisecond)
				ticker := time.NewTicker(25 * time.Millisecond)
				defer ticker.Stop()
				var times [samples]time.Duration
				for j := range samples {
					<-ticker.C
					value := fmt.Sprintf("tenant-%d-%s-%d", i, phase, j)
					start := time.Now()
					pubs[i].publish("events", []byte(value), 0)
					got, ok := subs[i].read(waitFor)
					if !ok || got.FixedHeader.Type != packets.Publish || string(got.Payload) != value {
						t.Errorf("%s tenant=%d seq=%d read=%t type=%d payload=%q", phase, i, j, ok, got.FixedHeader.Type, got.Payload)
						return
					}
					times[j] = time.Since(start)
				}
				slices.Sort(times[:])
				p99[i] = times[(samples*99+99)/100-1]
			})
		}
		runs.Wait()
		close(done)
		flood.Wait()
		if t.Failed() {
			return
		}
		if phase == "alone" {
			baseline = p99
		}
		var outside int
		for i, v := range p99 {
			t.Logf("%s tenant=%d received=%d p99=%v delta=%+.1f%%", phase, i, samples, v, 100*(float64(v)/float64(baseline[i])-1))
			if v*10 >= baseline[i]*11 {
				outside++
			}
		}
		if phase != "alone" {
			t.Logf("%s p99 increase >= 10%% in %d/%d namespaces", phase, outside, healthy)
		}
		var attempted, accepted, forced, blocked int64
		for _, h := range hooks {
			stats := h.GuardStats()
			attempted += stats.Attempts
			accepted += h.Snapshot().PublishIn
			forced += stats.Disconnected
			blocked += stats.Rejected
		}
		t.Logf("%s noisy attempts=%d accepted=%d disconnects=%d guard_refusals=%d", phase, attempted, accepted, forced, blocked)
		switch phase {
		case "enforce":
			require.Positive(t, forced)
			require.Positive(t, blocked)
		case "observe":
			require.Greater(t, attempted, int64(1000))
			require.Zero(t, forced)
		}
	}
}

func floodGuardTenant(t *testing.T, nodes []*sharedNode, s mqtt.NamespaceScope, c *client, done <-chan struct{}) {
	var buf bytes.Buffer
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish}, ProtocolVersion: 5, TopicName: "events", Payload: bytes.Repeat([]byte("x"), 512)}
	if err := pk.PublishEncode(&buf); err != nil {
		t.Error(err)
		return
	}
	batch := bytes.Repeat(buf.Bytes(), 16)
	for i := 1; ; i++ {
		// Drain DISCONNECT concurrently so a rejected publisher cannot
		// block the writer on the synchronous test pipe.
		if c != nil {
			go func(c *client) { _, _ = c.read(30 * time.Second) }(c)
			_ = c.conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
			for {
				select {
				case <-done:
					_ = c.conn.Close()
					return
				default:
				}
				if _, err := c.conn.Write(batch); err != nil {
					break
				}
			}
			_ = c.conn.Close()
		}
		select {
		case <-done:
			return
		case <-time.After(time.Second):
		}
		next, ack, err := dial(t, nodes[i%3].node, "pub", connectOptions{user: s.ID})
		if err != nil {
			t.Error(err)
			return
		}
		if ack.ReasonCode == packets.ErrConnectionRateExceeded.Code {
			_ = next.conn.Close()
			c = nil
		} else if ack.ReasonCode == packets.CodeSuccess.Code {
			c = next
		} else {
			t.Errorf("unexpected reconnect code %x", ack.ReasonCode)
			return
		}
	}
}
