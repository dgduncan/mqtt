// SPDX-License-Identifier: MIT

package tenant

import (
	"context"
	"encoding/base64"
	"fmt"
	"sort"
	"strconv"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/go-redis/redis/v8"
)

// Ledger uses the host's existing Redis/Valkey pool. Use a different prefix
// for each independent broker group. The caller owns the pool.
type Ledger struct {
	db     redis.UniversalClient
	prefix string
}

func NewLedger(db redis.UniversalClient, prefix string) (*Ledger, error) {
	if db == nil || prefix == "" {
		return nil, ErrInvalidOptions
	}
	return &Ledger{db, prefix}, nil
}

func (l *Ledger) key(s mqtt.NamespaceScope, start time.Time) string {
	return fmt.Sprintf("%s:usage:v1:%s:%d:%s", l.prefix,
		base64.RawURLEncoding.EncodeToString([]byte(s.ID)), s.Generation, start.UTC().Format("200601"))
}

// Keep one sequence per run alongside the monthly aggregate. An ambiguous
// timeout is retried with exactly the same sequence and delta. Compare
// fixed-width decimal strings so Lua never rounds an epoch or byte count.
var applyBatch = redis.NewScript(`
local key=KEYS[1]
local fields={'in','out','bytes_in','bytes_out','dropped','rejected','seconds'}
local last=redis.call('HGET',key,ARGV[1])
if not last or last < ARGV[2] then
  for i,field in ipairs(fields) do
    redis.call('HINCRBY',key,field,ARGV[i+2])
  end
  redis.call('HSET',key,ARGV[1],ARGV[2])
  redis.call('EXPIRE',key,93*24*60*60)
end
return redis.call('HMGET',key,unpack(fields))`)

type batch struct {
	start        time.Time
	sequence     uint64
	total, delta Counters
}

func parseTotals(values []interface{}) (Counters, error) {
	var c Counters
	fields := []*int64{&c.PublishIn, &c.PublishOut, &c.BytesIn, &c.BytesOut, &c.Dropped, &c.Rejected, &c.ConnSeconds}
	if len(values) != len(fields) {
		return c, fmt.Errorf("invalid usage ledger response")
	}
	for i, x := range values {
		if x == nil {
			continue
		}
		s, ok := x.(string)
		if !ok {
			return Counters{}, fmt.Errorf("invalid usage counter type")
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 0 {
			return Counters{}, fmt.Errorf("invalid usage counter %d", i)
		}
		*fields[i] = n
	}
	return c, nil
}

// Totals reads the aggregate through each member's latest successful write.
func (l *Ledger) Totals(ctx context.Context, s mqtt.NamespaceScope, at time.Time) (Counters, error) {
	if !s.Valid() || at.IsZero() {
		return Counters{}, ErrInvalidOptions
	}
	values, err := l.db.HMGet(ctx, l.key(s, at), "in", "out", "bytes_in", "bytes_out", "dropped", "rejected", "seconds").Result()
	if err != nil {
		return Counters{}, err
	}
	return parseTotals(values)
}

func (l *Ledger) apply(ctx context.Context, s mqtt.NamespaceScope, run string, b batch) (Counters, error) {
	d := b.delta
	result, err := applyBatch.Run(ctx, l.db, []string{l.key(s, b.start)}, "seq:"+run, fmt.Sprintf("%020d", b.sequence),
		d.PublishIn, d.PublishOut, d.BytesIn, d.BytesOut, d.Dropped, d.Rejected, d.ConnSeconds).Result()
	if err != nil {
		return Counters{}, err
	}
	values, ok := result.([]interface{})
	if !ok {
		return Counters{}, fmt.Errorf("invalid usage ledger reply")
	}
	return parseTotals(values)
}

func (h *Hook) confirm(b batch, group Counters, at time.Time) error {
	remote := group.minus(b.total)
	if remote.PublishIn < 0 || remote.PublishOut < 0 || remote.BytesIn < 0 || remote.BytesOut < 0 ||
		remote.Dropped < 0 || remote.Rejected < 0 || remote.ConnSeconds < 0 {
		return fmt.Errorf("shared usage ledger is behind local usage")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.period(b.start)
	wasHeld := h.held(at)
	p.remote, p.synced, p.lastSync = remote, b.total, at
	if a := h.allowance; a != nil && a.PeriodStart.Equal(b.start) {
		h.arm(p)
		if !wasHeld && h.held(at) {
			h.request()
		}
	}
	return nil
}

func (h *Hook) commit(ctx context.Context) (Counters, error) {
	b := *h.pending
	at := h.opts.Now()
	group, err := h.opts.Ledger.apply(ctx, h.scope, h.run, b)
	if err != nil {
		return Counters{}, err
	}
	if err = h.confirm(b, group, at); err != nil {
		return Counters{}, err
	}
	h.pending = nil
	return group, nil
}

// Sync sends unsynchronized usage, including the previous month if needed,
// and refreshes this member's view of group spending. Invoke periodically,
// on FlushRequested and at shutdown. The caller supplies a bounded context.
// Packet processing continues while the store is unavailable.
func (h *Hook) Sync(ctx context.Context) (Counters, error) {
	h.syncMu.Lock()
	defer h.syncMu.Unlock()
	if h.opts.Ledger == nil {
		return Counters{}, ErrNoLedger
	}
	if h.pending != nil {
		if _, err := h.commit(ctx); err != nil {
			return Counters{}, err
		}
	}
	h.mu.Lock()
	now := h.opts.Now()
	h.accrue(now)
	current := month(now)
	cur := h.period(current).total
	var batches []batch
	for start, p := range h.periods {
		if p.total != p.synced {
			batches = append(batches, batch{start: start, total: p.total, delta: p.total.minus(p.synced)})
		}
	}
	h.mu.Unlock()
	sort.Slice(batches, func(i, j int) bool { return batches[i].start.Before(batches[j].start) })
	var group Counters
	updated := false
	for _, b := range batches {
		h.sequence++
		b.sequence = h.sequence
		h.pending = &b
		totals, err := h.commit(ctx)
		if err != nil {
			return Counters{}, err
		}
		if b.start.Equal(current) {
			group, updated = totals, true
		}
	}
	if updated {
		return group, nil
	}
	group, err := h.opts.Ledger.Totals(ctx, h.scope, current)
	if err != nil {
		return Counters{}, err
	}
	return group, h.confirm(batch{start: current, total: cur}, group, now)
}
