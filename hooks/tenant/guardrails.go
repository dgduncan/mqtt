// SPDX-License-Identifier: MIT

package tenant

import (
	"math"
	"slices"
	"sync"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/packets"
)

type GuardMode uint8

const (
	Observe GuardMode = iota
	Enforce
)

// Rate is a token bucket. Set both fields to zero to disable it.
// Fractional rates support policies such as five reconnects in ten seconds.
type Rate struct {
	PerSecond float64
	Burst     int
}

// Guardrails is copied on registration. All thresholds are optional.
// Tenant rates and bursts are divided between members, like accepted ingress.
type Guardrails struct {
	Mode                           GuardMode
	MaxDevices                     int // default 1024 per member and per shared strike table
	EventBuffer                    int // zero disables device events
	ReportPerSecond                int
	SustainedPerSecond             int
	ConsecutiveSeconds             int
	ImmediatePerSecond             int // exact trailing second
	ClientBytes, TenantBytes       Rate
	ClientConnects, TenantConnects Rate
	SubscriptionChanges            Rate // combined SUBSCRIBE and UNSUBSCRIBE packets per device
	TenantDeliveryBytes            Rate
	MaxDeliveryWait                time.Duration
	IdleTimeout, WriteTimeout      time.Duration
	Cooldowns                      []time.Duration
	ResetAfter                     time.Duration
	StoreTimeout                   time.Duration
}

const (
	ReasonHighRate       = "high_rate"
	ReasonSustained      = "sustained_rate"
	ReasonFlood          = "publish_flood"
	ReasonClientBytes    = "client_bytes"
	ReasonTenantBytes    = "tenant_bytes"
	ReasonClientConnects = "client_connects"
	ReasonTenantConnects = "tenant_connects"
	ReasonChurn          = "subscription_churn"
	ReasonCapacity       = "guard_capacity"
	ReasonCooldown       = "cooldown"
	ReasonStore          = "cooldown_store"
	ReasonIdle           = "idle"
	ReasonStalled        = "stalled_write"
	ReasonDelivery       = "delivery_bytes"
)

// GuardEvent carries device detail for the host, never a metric label.
// Observed and Limit are counts for rate triggers and bytes for byte buckets.
type GuardEvent struct {
	At                  time.Time
	Principal, ClientID string
	Decision            mqtt.Admission
	Observed, Limit     int
	Mode                GuardMode
}

// PublishRefusals accounts for AllowPublish decisions. A refusal here does
// not change the device's cooldown level, even in enforcement mode.
type PublishRefusals struct {
	ClientRate, TenantRate, Allowance, Capacity int64
}

// GuardStats is member-local. Snapshot() holds accepted traffic and normal
// quota refusals. Decisions counts proposals in either mode by fixed reason.
type GuardStats struct {
	PublishRefusals                                       PublishRefusals
	Attempts, AttemptBytes, Connects, SubscriptionChanges int64
	Rejected, Disconnected, LostEvents                    int64
	Decisions                                             map[string]int64
}

type Attempts struct {
	Count, Bytes int64
}

type deviceKey struct{ principal, id string }

type deviceState struct {
	Attempts
	last                           time.Time
	bytes, connects, subscriptions bucket
	window                         time.Time
	count, consecutive             int
	recent                         []int64
	next                           int
}

type guardState struct {
	mu                          sync.Mutex
	cfg                         Guardrails
	idle                        time.Duration
	sweep                       time.Time
	devices                     map[deviceKey]*deviceState
	tenantBytes, tenantConnects bucket
	delivery                    bucket
	stats                       GuardStats
	events                      chan GuardEvent
}

var _ mqtt.NamespacePacketGuard = (*Hook)(nil)
var _ mqtt.NamespaceConnectionGuard = (*Hook)(nil)

func newGuard(opts Options) (*guardState, error) {
	c := *opts.Guardrails
	if c.MaxDevices == 0 {
		c.MaxDevices = 1024
	}
	if c.StoreTimeout == 0 {
		c.StoreTimeout = 500 * time.Millisecond
	}
	if c.Mode > Enforce || c.MaxDevices < 1 || c.EventBuffer < 0 || c.ReportPerSecond < 0 ||
		c.SustainedPerSecond < 0 || c.ConsecutiveSeconds < 0 || (c.SustainedPerSecond == 0) != (c.ConsecutiveSeconds == 0) ||
		c.ImmediatePerSecond < 0 || c.StoreTimeout < 0 || c.ResetAfter < 0 {
		return nil, ErrInvalidOptions
	}
	if len(c.Cooldowns) != 0 {
		if opts.Ledger == nil || c.ResetAfter < time.Millisecond {
			return nil, ErrInvalidOptions
		}
		c.Cooldowns = slices.Clone(c.Cooldowns)
		for i, d := range c.Cooldowns {
			if d < time.Millisecond || d%time.Millisecond != 0 || d > c.ResetAfter || i > 0 && d < c.Cooldowns[i-1] {
				return nil, ErrInvalidOptions
			}
		}
	}
	if c.IdleTimeout < 0 || c.WriteTimeout < 0 || c.MaxDeliveryWait < 0 {
		return nil, ErrInvalidOptions
	}
	for _, rate := range []*Rate{&c.TenantBytes, &c.TenantConnects, &c.TenantDeliveryBytes} {
		if rate.Burst != 0 && rate.Burst < opts.Members {
			return nil, ErrInvalidOptions
		}
		burst := rate.Burst / opts.Members
		if opts.MemberIndex < rate.Burst%opts.Members {
			burst++
		}
		rate.Burst = burst
		rate.PerSecond /= float64(opts.Members)
	}
	// Two adjacent one-second windows may contain attempts almost two
	// seconds apart. Keep both until a whole window has been quiet.
	idle := 2 * time.Second
	for _, r := range []Rate{c.ClientBytes, c.TenantBytes, c.ClientConnects, c.TenantConnects, c.SubscriptionChanges, c.TenantDeliveryBytes} {
		if r.PerSecond < 0 || math.IsNaN(r.PerSecond) || math.IsInf(r.PerSecond, 0) || r.Burst < 0 || (r.Burst == 0) != (r.PerSecond == 0) {
			return nil, ErrInvalidOptions
		}
		if r.Burst > 0 {
			fill := math.Ceil(float64(r.Burst) / r.PerSecond * float64(time.Second))
			if fill >= math.MaxInt64 {
				return nil, ErrInvalidOptions
			}
			idle = max(idle, time.Duration(fill))
		}
	}
	g := &guardState{cfg: c, idle: idle, devices: make(map[deviceKey]*deviceState)}
	g.stats.Decisions = make(map[string]int64)
	if c.EventBuffer > 0 {
		g.events = make(chan GuardEvent, c.EventBuffer)
	}
	return g, nil
}

func (h *Hook) GuardEvents() <-chan GuardEvent {
	if h.guard == nil {
		return nil
	}
	return h.guard.events
}

func (h *Hook) GuardStats() GuardStats {
	h.mu.Lock()
	refusals := h.refusals
	h.mu.Unlock()
	g := h.guard
	if g == nil {
		return GuardStats{PublishRefusals: refusals}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats
	s.PublishRefusals = refusals
	s.Decisions = make(map[string]int64, len(g.stats.Decisions))
	for k, v := range g.stats.Decisions {
		s.Decisions[k] = v
	}
	return s
}

// DeviceAttempts covers the current local activity record. Idle devices
// expire after their longest bucket has refilled.
func (h *Hook) DeviceAttempts(principal, id string) Attempts {
	g := h.guard
	if g == nil {
		return Attempts{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if d := g.devices[deviceKey{principal, id}]; d != nil {
		return d.Attempts
	}
	return Attempts{}
}

func (g *guardState) device(k deviceKey, now time.Time) *deviceState {
	if g.sweep.IsZero() || now.Sub(g.sweep) >= time.Second {
		for key, d := range g.devices {
			if now.Sub(d.last) >= g.idle {
				delete(g.devices, key)
			}
		}
		g.sweep = now
	}
	d := g.devices[k]
	if d == nil {
		if len(g.devices) >= g.cfg.MaxDevices {
			return nil
		}
		d = new(deviceState)
		g.devices[k] = d
	}
	d.last = now
	return d
}

// Spend only available tokens. A refusal never creates debt for the next
// device. Charge both attempted-traffic buckets independently of acceptance.
func (b *bucket) spend(now time.Time, r Rate, cost int) (bool, time.Duration) {
	if r.Burst == 0 {
		return true, 0
	}
	if b.at.IsZero() {
		b.tokens = float64(r.Burst)
		b.at = now
	} else if now.After(b.at) {
		b.tokens = min(float64(r.Burst), b.tokens+now.Sub(b.at).Seconds()*r.PerSecond)
		b.at = now
	}
	if b.tokens < float64(cost) {
		if cost > r.Burst {
			return false, 0
		}
		return false, time.Duration(math.Ceil((float64(cost) - b.tokens) / r.PerSecond * float64(time.Second)))
	}
	b.tokens -= float64(cost)
	return true, 0
}

func (g *guardState) decide(k deviceKey, now time.Time, action mqtt.AdmissionAction, reason string, retry time.Duration, observed, limit int) mqtt.Admission {
	decision := mqtt.Admission{Action: action, Reason: reason, RetryAfter: retry}
	g.stats.Decisions[reason]++
	if g.events != nil {
		select {
		case g.events <- GuardEvent{now, k.principal, k.id, decision, observed, limit, g.cfg.Mode}:
		default:
			g.stats.LostEvents++
		}
	}
	if g.cfg.Mode == Observe {
		decision.Action = mqtt.Allow
	}
	switch decision.Action {
	case mqtt.Reject:
		g.stats.Rejected++
	case mqtt.Disconnect:
		g.stats.Disconnected++
	}
	return decision
}

// Keep at most the last N timestamps. Replacing the oldest one avoids
// fixed-window boundary gaps and does not allocate on sustained overflow.
func (d *deviceState) flooding(now time.Time, limit int) bool {
	if limit == 0 {
		return false
	}
	if len(d.recent) < limit {
		d.recent = append(d.recent, now.UnixNano())
	} else {
		d.recent[d.next] = now.UnixNano()
		d.next = (d.next + 1) % limit
	}
	return len(d.recent) == limit && now.UnixNano()-d.recent[d.next] < int64(time.Second)
}

func (d *deviceState) countWindow(now time.Time, threshold int) {
	if d.window.IsZero() {
		d.window = now
	}
	if elapsed := now.Sub(d.window); elapsed >= time.Second {
		if elapsed < 2*time.Second && d.count >= threshold {
			d.consecutive++
		} else {
			d.consecutive = 0
		}
		d.window = d.window.Add(elapsed.Truncate(time.Second))
		d.count = 0
	}
	d.count++
}

func (h *Hook) AdmitPacket(principal, id string, typ byte, size int) mqtt.Admission {
	g := h.guard
	if g == nil || size <= 0 || typ != packets.Publish && typ != packets.Subscribe && typ != packets.Unsubscribe {
		return mqtt.Admission{}
	}
	k := deviceKey{principal, id}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := h.opts.Now()
	c := g.cfg
	d := g.device(k, now)
	if typ != packets.Publish {
		g.stats.SubscriptionChanges++
		if c.SubscriptionChanges.Burst == 0 {
			return mqtt.Admission{}
		}
		if d == nil {
			return g.decide(k, now, mqtt.Disconnect, ReasonCapacity, time.Second, 0, c.MaxDevices)
		}
		if ok, retry := d.subscriptions.spend(now, c.SubscriptionChanges, 1); !ok {
			return g.decide(k, now, mqtt.Disconnect, ReasonChurn, retry, 1, c.SubscriptionChanges.Burst)
		}
		return mqtt.Admission{}
	}

	g.stats.Attempts++
	g.stats.AttemptBytes += int64(size)
	groupOK, groupRetry := g.tenantBytes.spend(now, c.TenantBytes, size)
	if d == nil {
		return g.decide(k, now, mqtt.Reject, ReasonCapacity, time.Second, 0, c.MaxDevices)
	}
	d.Count++
	d.Bytes += int64(size)
	clientOK, clientRetry := d.bytes.spend(now, c.ClientBytes, size)
	d.countWindow(now, c.SustainedPerSecond)
	if d.count == c.ReportPerSecond {
		g.decide(k, now, mqtt.Allow, ReasonHighRate, 0, d.count, c.ReportPerSecond)
	}
	if d.flooding(now, c.ImmediatePerSecond) {
		return g.decide(k, now, mqtt.Disconnect, ReasonFlood, time.Second, c.ImmediatePerSecond, c.ImmediatePerSecond)
	}
	if c.SustainedPerSecond > 0 && d.count >= c.SustainedPerSecond && d.consecutive+1 >= c.ConsecutiveSeconds {
		return g.decide(k, now, mqtt.Disconnect, ReasonSustained, time.Second, d.count, c.SustainedPerSecond)
	}
	if !clientOK {
		return g.decide(k, now, mqtt.Reject, ReasonClientBytes, clientRetry, size, c.ClientBytes.Burst)
	}
	if !groupOK {
		return g.decide(k, now, mqtt.Reject, ReasonTenantBytes, groupRetry, size, c.TenantBytes.Burst)
	}
	return mqtt.Admission{}
}
