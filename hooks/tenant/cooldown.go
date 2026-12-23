// SPDX-License-Identifier: MIT

package tenant

import (
	"context"
	"crypto/sha256"
	"fmt"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/go-redis/redis/v8"
)

// Two keys in one cluster slot per generation. Server time avoids comparing
// broker clocks. Reading a cooldown never extends it. Simultaneous disconnects
// during the same penalty count once, including an ambiguous write retry.
var strikeScript = redis.NewScript(`
local ts = redis.call('TIME')
local now = tonumber(ts[1])*1000 + math.floor(tonumber(ts[2])/1000)
local id, reset, cap = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local last = tonumber(redis.call('ZSCORE', KEYS[1], id))
local level = 0
if last and last > now-reset then
  level = math.min(tonumber(redis.call('HGET', KEYS[2], id)), #ARGV-4)
  local remaining = last + tonumber(ARGV[4+level]) - now
  if remaining > 0 then return remaining end
end
if ARGV[4] == 'check' then return 0 end
local stale = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now-reset, 'LIMIT', 0, 64)
for _,old in ipairs(stale) do
  redis.call('HDEL', KEYS[2], old)
  redis.call('ZREM', KEYS[1], old)
end
if not last and redis.call('ZCARD', KEYS[1]) >= cap then return -1 end
level = math.min(level + 1, #ARGV-4)
redis.call('ZADD', KEYS[1], now, id)
redis.call('HSET', KEYS[2], id, level)
redis.call('PEXPIRE', KEYS[1], reset)
redis.call('PEXPIRE', KEYS[2], reset)
return tonumber(ARGV[4+level])
`)

func (h *Hook) cooldown(k deviceKey, record bool) (time.Duration, string) {
	c := h.guard.cfg
	if len(c.Cooldowns) == 0 || c.Mode == Observe {
		return 0, ""
	}
	l := h.opts.Ledger
	prefix := fmt.Sprintf("%s:guard:v1:{%x:%d}", l.prefix, sha256.Sum256([]byte(h.scope.ID)), h.scope.Generation)
	// Length framing keeps (ab,c) distinct from (a,bc), even for binary IDs.
	id := sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(k.principal), k.principal, k.id)))
	op := "check"
	if record {
		op = "record"
	}
	args := []any{id[:], c.ResetAfter.Milliseconds(), c.MaxDevices, op}
	for _, d := range c.Cooldowns {
		args = append(args, d.Milliseconds())
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.StoreTimeout)
	defer cancel()
	ms, err := strikeScript.Run(ctx, l.db, []string{prefix + ":last", prefix + ":levels"}, args...).Int64()
	if err != nil {
		return c.StoreTimeout, ReasonStore
	}
	if ms < 0 {
		return c.Cooldowns[0], ReasonCapacity
	}
	if ms > 0 {
		return time.Duration(ms) * time.Millisecond, ReasonCooldown
	}
	return 0, ""
}

func (h *Hook) AdmitConnect(principal, id string) mqtt.Admission {
	g := h.guard
	if g == nil {
		return mqtt.Admission{}
	}
	k := deviceKey{principal, id}
	decision := g.connect(k, h.opts.Now())
	if decision.Action != mqtt.Allow || g.cfg.Mode == Observe {
		return decision
	}
	// Never hold packet or metering locks while consulting the store.
	retry, reason := h.cooldown(k, false)
	if reason == "" {
		return mqtt.Admission{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.decide(k, h.opts.Now(), mqtt.Reject, reason, retry, 0, 0)
}

func (g *guardState) connect(k deviceKey, now time.Time) mqtt.Admission {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stats.Connects++
	c := g.cfg
	if ok, retry := g.tenantConnects.spend(now, c.TenantConnects, 1); !ok {
		return g.decide(k, now, mqtt.Reject, ReasonTenantConnects, retry, 1, c.TenantConnects.Burst)
	}
	if c.ClientConnects.Burst != 0 {
		d := g.device(k, now)
		if d == nil {
			return g.decide(k, now, mqtt.Reject, ReasonCapacity, time.Second, 0, c.MaxDevices)
		}
		if ok, retry := d.connects.spend(now, c.ClientConnects, 1); !ok {
			return g.decide(k, now, mqtt.Reject, ReasonClientConnects, retry, 1, c.ClientConnects.Burst)
		}
	}
	return mqtt.Admission{}
}

func (h *Hook) OnGuardDisconnect(principal, id string, decision mqtt.Admission) {
	g := h.guard
	if g == nil || decision.Action != mqtt.Disconnect || g.cfg.Mode != Enforce {
		return
	}
	switch decision.Reason {
	case ReasonFlood, ReasonSustained, ReasonChurn:
	default:
		return
	}
	k := deviceKey{principal, id}
	delay, reason := h.cooldown(k, true)
	if reason == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	// This event carries the actual shared delay. A full or unavailable
	// store is observable separately from a successfully recorded strike.
	g.decide(k, h.opts.Now(), mqtt.Allow, reason, delay, 0, 0)
}
