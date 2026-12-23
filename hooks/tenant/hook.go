// SPDX-License-Identifier: MIT

// Package tenant implements namespace-local policy enforcement and usage
// metering for embedded MQTT services. Packet callbacks perform no network I/O.
package tenant

import (
	"errors"
	"sync"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/rs/xid"
)

// Counters records accepted publishes, subscriber writes and connection
// seconds. Dropped and Rejected are operational, not additional traffic.
type Counters struct {
	PublishIn   int64 `json:"publish_in"`
	PublishOut  int64 `json:"publish_out"`
	BytesIn     int64 `json:"bytes_in"`
	BytesOut    int64 `json:"bytes_out"`
	Dropped     int64 `json:"dropped"`
	Rejected    int64 `json:"rejected"`
	ConnSeconds int64 `json:"conn_seconds"`
}

// Allowance is the absolute egress ceiling for one namespace generation in
// one UTC month. A zero limit holds new publishes. Remove a cap explicitly
// with a newer Unlimited revision.
type Allowance struct {
	PeriodStart   time.Time
	Revision      int64
	BytesOutLimit int64
	Unlimited     bool
}

type StorageLimits = mqtt.StorageLimits

type Options struct {
	// Zero disables each of the following limits.
	MaxSubscriptions           int
	PublishRatePerSecond       int // per client ID on this member
	TenantPublishRatePerSecond int // split across the fixed member slots
	// Assign each broker a unique zero-based slot. Members defaults to one.
	MemberIndex int
	Members     int
	// Ledger shares usage between brokers. A capped hook requires a successful
	// Sync for its current period before opening and at least every MaxSyncAge.
	Ledger     *Ledger
	MaxSyncAge time.Duration
	Allowance  *Allowance
	Now        func() time.Time
	// Guardrails is opt-in. Existing publish, subscription and allowance
	// limits remain in force even when guardrails run in observation mode.
	Guardrails *Guardrails
	// Storage is part of the cluster's replicated namespace configuration.
	// It requires a coordinator backed by a shared state store.
	Storage *StorageLimits
}

var (
	ErrInvalidOptions = errors.New("invalid tenant hook options")
	ErrStaleAllowance = errors.New("stale or conflicting tenant allowance")
	ErrNoLedger       = errors.New("tenant hook has no shared ledger")
)

type period struct {
	total    Counters
	fraction int64 // connection nanoseconds carried into the next sample
	synced   Counters
	remote   Counters // last known group totals less our synchronized share
	lastSync time.Time
}

// Hook is owned by one member and one namespace incarnation. Snapshot and
// TakeUsage are local. Sync returns the group totals for the current month.
type Hook struct {
	scope      mqtt.NamespaceScope
	opts       Options
	memberRate int
	run        string
	wake       chan struct{}
	guard      *guardState
	storage    StorageLimits

	mu               sync.Mutex
	clients          map[string]bucket
	group            bucket
	sweep            time.Time
	all              Counters
	refusals         PublishRefusals
	periods          map[time.Time]*period
	deltas           map[time.Time]Counters
	connected        int64
	lastClient, mark time.Time
	allowance        *Allowance
	nextFlush        int64

	syncMu   sync.Mutex // never acquired by packet processing
	sequence uint64
	pending  *batch
}

var _ mqtt.NamespaceHook = (*Hook)(nil)

// Register installs a fresh hook and returns both handles to the host.
// Register the returned namespace with the credential resolver only after
// the initial Sync succeeds for a capped shared tenant.
func Register(server *mqtt.Server, scope mqtt.NamespaceScope, acl mqtt.NamespaceACL, limits mqtt.NamespaceLimits, opts Options) (*mqtt.Namespace, *Hook, error) {
	h, err := New(scope, opts)
	if err != nil {
		return nil, nil, err
	}
	ns, err := server.RegisterNamespaceWithHook(scope, acl, limits, h)
	if err != nil {
		return nil, nil, err
	}
	return ns, h, nil
}

func New(scope mqtt.NamespaceScope, opts Options) (*Hook, error) {
	if opts.Members == 0 {
		opts.Members = 1
	}
	if !scope.Valid() || opts.Members < 1 || opts.MemberIndex < 0 || opts.MemberIndex >= opts.Members ||
		opts.MaxSubscriptions < 0 || opts.PublishRatePerSecond < 0 || opts.TenantPublishRatePerSecond < 0 || opts.MaxSyncAge < 0 {
		return nil, ErrInvalidOptions
	}
	if opts.MaxSyncAge == 0 {
		opts.MaxSyncAge = 30 * time.Second
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	rate := opts.TenantPublishRatePerSecond / opts.Members
	if opts.MemberIndex < opts.TenantPublishRatePerSecond%opts.Members {
		rate++
	}
	h := &Hook{scope: scope, opts: opts, memberRate: rate, run: xid.New().String(), wake: make(chan struct{}, 1),
		clients: make(map[string]bucket), periods: make(map[time.Time]*period), deltas: make(map[time.Time]Counters)}
	if opts.Storage != nil {
		if !opts.Storage.Valid() {
			return nil, ErrInvalidOptions
		}
		h.storage = *opts.Storage
	}
	if opts.Guardrails != nil {
		var err error
		if h.guard, err = newGuard(opts); err != nil {
			return nil, err
		}
	}
	if opts.Allowance != nil {
		if err := h.SetAllowance(*opts.Allowance); err != nil {
			return nil, err
		}
	}
	return h, nil
}

func (h *Hook) Scope() mqtt.NamespaceScope { return h.scope }

func (h *Hook) NamespaceStorageLimits() StorageLimits { return h.storage }

// FlushRequested signals approaching or exhausted credit without calling a
// host callback on a packet goroutine. Requests coalesce until consumed.
func (h *Hook) FlushRequested() <-chan struct{} { return h.wake }
func (h *Hook) request() {
	select {
	case h.wake <- struct{}{}:
	default:
	}
}

func month(t time.Time) time.Time {
	y, m, _ := t.UTC().Date()
	return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
}

func (h *Hook) period(start time.Time) *period {
	p := h.periods[start]
	if p == nil {
		p = &period{}
		h.periods[start] = p
	}
	return p
}

// SetAllowance rejects out-of-order and conflicting updates. Replaying a
// revision never grants fresh credit. A capped hook waits for the next
// month's policy instead of silently renewing an expired allocation.
func (h *Hook) SetAllowance(a Allowance) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if a.Revision < 0 || a.BytesOutLimit < 0 || a.PeriodStart.IsZero() || !a.PeriodStart.Equal(month(a.PeriodStart)) ||
		!a.Unlimited && h.opts.Members > 1 && h.opts.Ledger == nil {
		return ErrInvalidOptions
	}
	a.PeriodStart = a.PeriodStart.UTC()
	if !a.PeriodStart.Equal(month(h.opts.Now())) {
		return ErrStaleAllowance
	}
	if prev := h.allowance; prev != nil {
		if a == *prev {
			return nil
		}
		if a.PeriodStart.Before(prev.PeriodStart) || a.PeriodStart.Equal(prev.PeriodStart) && a.Revision <= prev.Revision {
			return ErrStaleAllowance
		}
	}
	h.allowance = &a
	h.arm(h.period(a.PeriodStart))
	if h.held(h.opts.Now()) {
		h.request()
	}
	return nil
}

func (h *Hook) arm(p *period) {
	h.nextFlush = 0
	if a := h.allowance; a != nil && !a.Unlimited {
		used := p.total.BytesOut + p.remote.BytesOut
		if used >= a.BytesOutLimit {
			return
		}
		h.nextFlush = used + min(a.BytesOutLimit-used, max((a.BytesOutLimit-used)/4, 1<<20))
	}
}

func (h *Hook) held(now time.Time) bool {
	a := h.allowance
	if a == nil || a.Unlimited {
		return false
	}
	if !a.PeriodStart.Equal(month(now)) {
		return true
	}
	p := h.period(a.PeriodStart)
	return h.opts.Ledger != nil && (p.lastSync.IsZero() || now.Sub(p.lastSync) >= h.opts.MaxSyncAge) ||
		p.total.BytesOut+p.remote.BytesOut >= a.BytesOutLimit
}

func (h *Hook) Held() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.held(h.opts.Now())
}

func (h *Hook) AllowSubscription(held int) bool {
	return h.opts.MaxSubscriptions == 0 || held < h.opts.MaxSubscriptions
}

type bucket struct {
	at     time.Time
	tokens float64
}

func (b bucket) refill(now time.Time, rate int) bucket {
	if b.at.IsZero() {
		return bucket{now, float64(rate)}
	}
	if now.After(b.at) {
		b.tokens = min(float64(rate), b.tokens+now.Sub(b.at).Seconds()*float64(rate))
		b.at = now
	}
	return b
}

// AllowPublish spends both tokens or neither. Client buckets survive a
// local reconnect until the client has been idle long enough to refill.
func (h *Hook) AllowPublish(id string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.opts.Now()
	if h.held(now) {
		h.refusals.Allowance++
		h.request()
		return false
	}
	group := h.group
	if h.opts.TenantPublishRatePerSecond > 0 {
		group = group.refill(now, h.memberRate)
		if group.tokens < 1 {
			h.refusals.TenantRate++
			return false
		}
	}
	if rate := h.opts.PublishRatePerSecond; rate > 0 {
		if now.Sub(h.sweep) >= time.Second {
			for k, b := range h.clients {
				if now.Sub(b.at) >= time.Second {
					delete(h.clients, k)
				}
			}
			h.sweep = now
		}
		b, exists := h.clients[id]
		if !exists && h.guard != nil && h.guard.cfg.Mode == Enforce && len(h.clients) >= h.guard.cfg.MaxDevices {
			h.refusals.Capacity++
			return false
		}
		b = b.refill(now, rate)
		if b.tokens < 1 {
			h.refusals.ClientRate++
			return false
		}
		b.tokens--
		h.clients[id] = b
	}
	if h.opts.TenantPublishRatePerSecond > 0 {
		group.tokens--
		h.group = group
	}
	return true
}

func (c Counters) plus(d Counters) Counters {
	return Counters{c.PublishIn + d.PublishIn, c.PublishOut + d.PublishOut, c.BytesIn + d.BytesIn, c.BytesOut + d.BytesOut,
		c.Dropped + d.Dropped, c.Rejected + d.Rejected, c.ConnSeconds + d.ConnSeconds}
}
func (c Counters) minus(d Counters) Counters {
	return Counters{c.PublishIn - d.PublishIn, c.PublishOut - d.PublishOut, c.BytesIn - d.BytesIn, c.BytesOut - d.BytesOut,
		c.Dropped - d.Dropped, c.Rejected - d.Rejected, c.ConnSeconds - d.ConnSeconds}
}

func (h *Hook) add(start time.Time, d Counters) *period {
	h.all = h.all.plus(d)
	p := h.period(start)
	p.total = p.total.plus(d)
	h.deltas[start] = h.deltas[start].plus(d)
	return p
}

func (h *Hook) record(d Counters) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.add(month(h.opts.Now()), d)
	if d.BytesOut > 0 && h.nextFlush > 0 && p.total.BytesOut+p.remote.BytesOut >= h.nextFlush {
		h.nextFlush = 0
		h.request()
	}
}

func (h *Hook) OnIngress(n int64)  { h.record(Counters{PublishIn: 1, BytesIn: n}) }
func (h *Hook) OnDelivery(n int64) { h.record(Counters{PublishOut: 1, BytesOut: n}) }
func (h *Hook) OnDrop()            { h.record(Counters{Dropped: 1}) }
func (h *Hook) OnQuotaExceeded()   { h.record(Counters{Rejected: 1}) }

// Integrate the number of live connections between changes. No client ID
// map is needed, including during overlaps on takeover.
func (h *Hook) accrue(now time.Time) {
	if h.connected == 0 {
		h.mark = now
		return
	}
	for h.mark.Before(now) {
		start := month(h.mark)
		end := start.AddDate(0, 1, 0)
		if end.After(now) {
			end = now
		}
		elapsed := end.Sub(h.mark)
		p := h.period(start)
		nanos := int64(elapsed%time.Second)*h.connected + p.fraction
		p.fraction = nanos % int64(time.Second)
		seconds := int64(elapsed/time.Second)*h.connected + nanos/int64(time.Second)
		if seconds > 0 {
			h.add(start, Counters{ConnSeconds: seconds})
		}
		h.mark = end
	}
}

func (h *Hook) OnConnection(connected bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.opts.Now()
	h.accrue(now)
	if connected {
		h.connected++
	} else if h.connected > 0 {
		h.connected--
	}
	h.lastClient = now
}
func (h *Hook) Activity() (time.Time, int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lastClient, h.connected
}
func (h *Hook) Snapshot() Counters {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.accrue(h.opts.Now())
	return h.all
}

// TakeUsage hands off local deltas by UTC month for the host's existing
// durable reporting journal. It does not advance the shared ledger cursor.
func (h *Hook) TakeUsage() (Counters, map[time.Time]Counters) {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := h.opts.Now()
	h.accrue(now)
	d := h.deltas
	h.deltas = make(map[time.Time]Counters)
	for start, p := range h.periods {
		if start.Before(month(now)) && (h.opts.Ledger == nil || p.synced == p.total) {
			delete(h.periods, start)
		}
	}
	return h.all, d
}
