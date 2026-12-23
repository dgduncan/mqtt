// SPDX-License-Identifier: MIT

package tenant

import (
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
)

var _ mqtt.NamespaceTransportGuard = (*Hook)(nil)

func (h *Hook) WatchConnections() bool {
	return h.guard != nil && (h.guard.cfg.IdleTimeout > 0 || h.guard.cfg.WriteTimeout > 0)
}

func (h *Hook) CheckConnection(principal, id string, idle, stalled time.Duration) mqtt.Admission {
	g := h.guard
	if g == nil {
		return mqtt.Admission{}
	}
	c := g.cfg
	reason, elapsed, limit := ReasonIdle, idle, c.IdleTimeout
	if c.WriteTimeout > 0 && stalled >= c.WriteTimeout {
		reason, elapsed, limit = ReasonStalled, stalled, c.WriteTimeout
	} else if limit == 0 || idle < limit {
		return mqtt.Admission{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.decide(deviceKey{principal, id}, h.opts.Now(), mqtt.Disconnect, reason, 0, int(elapsed/time.Millisecond), int(limit/time.Millisecond))
}

// Reserve the entire encoded frame, including repeats and subscriber-specific
// headers. Negative tokens represent already scheduled writes. Never hold the
// guard mutex while waiting on a subscriber or performing network I/O.
func (h *Hook) AdmitDelivery(principal, id string, size int) mqtt.Admission {
	g := h.guard
	if g == nil || g.cfg.TenantDeliveryBytes.Burst == 0 || size <= 0 {
		return mqtt.Admission{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := h.opts.Now()
	r := g.cfg.TenantDeliveryBytes
	ok, delay := g.delivery.spend(now, r, size)
	if ok {
		return mqtt.Admission{}
	}
	action := mqtt.Disconnect
	if delay > 0 && delay <= g.cfg.MaxDeliveryWait {
		action = mqtt.Allow
		g.delivery.tokens -= float64(size)
	}
	decision := g.decide(deviceKey{principal, id}, now, action, ReasonDelivery, delay, size, r.Burst)
	if g.cfg.Mode == Observe {
		return mqtt.Admission{}
	}
	return decision
}
