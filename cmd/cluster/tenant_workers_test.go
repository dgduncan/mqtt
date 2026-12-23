// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/require"
)

func workerLedger(t *testing.T) (*tenant.Ledger, *miniredis.Miniredis) {
	t.Helper()
	srv := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})
	t.Cleanup(func() { _ = db.Close() })
	ledger, err := tenant.NewLedger(db, "worker-test")
	require.NoError(t, err)
	return ledger, srv
}

func TestTenantWorkersDrainAndFinalSync(t *testing.T) {
	ledger, _ := workerLedger(t)
	scope := mqtt.NamespaceScope{ID: "org", Generation: 1}
	limit := int64(100)
	opts := tenant.Options{Ledger: ledger, Allowance: monthlyAllowance(time.Now(), limit)}
	peer, err := tenant.New(scope, opts)
	require.NoError(t, err)
	peer.OnDelivery(60)
	_, err = peer.Sync(t.Context())
	require.NoError(t, err)

	h, err := tenant.New(scope, opts)
	require.NoError(t, err)
	require.True(t, h.Held())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := tenantWorkers{hooks: []*tenant.Hook{h}, monthlyBytes: &limit, interval: time.Hour, timeout: time.Second}
	require.NoError(t, w.start(ctx, true))
	t.Cleanup(w.stop)
	require.False(t, h.Held())

	cancel() // Draining must still serve early flush requests.
	h.OnDelivery(40)
	require.True(t, h.Held())
	require.Eventually(t, func() bool {
		totals, err := ledger.Totals(t.Context(), scope, time.Now())
		return err == nil && totals.BytesOut == limit
	}, 2*time.Second, 5*time.Millisecond)
	h.OnIngress(17)
	w.stop()
	totals, err := ledger.Totals(t.Context(), scope, time.Now())
	require.NoError(t, err)
	require.Equal(t, tenant.Counters{BytesOut: 100, PublishOut: 2, BytesIn: 17, PublishIn: 1}, totals)
}

func TestTenantWorkersRolloverAndRetry(t *testing.T) {
	ledger, srv := workerLedger(t)
	scope := mqtt.NamespaceScope{ID: "org", Generation: 1}
	limit := int64(100)
	previous := monthlyAllowance(time.Now(), limit).PeriodStart.Add(-time.Minute)
	now := previous
	h, err := tenant.New(scope, tenant.Options{
		Ledger: ledger, Now: func() time.Time { return now },
		Allowance: monthlyAllowance(now, limit),
	})
	require.NoError(t, err)
	h.OnDelivery(limit)
	_, err = h.Sync(t.Context())
	require.NoError(t, err)
	require.True(t, h.Held())

	// The UTC month changed between registration and the first checkpoint.
	now = time.Now()
	w := tenantWorkers{hooks: []*tenant.Hook{h}, monthlyBytes: &limit, interval: 10 * time.Millisecond, timeout: time.Second}
	srv.SetError("ERR offline")
	require.ErrorContains(t, w.start(t.Context(), true), "initial usage sync")
	require.True(t, h.Held())
	srv.SetError("")
	require.NoError(t, w.start(t.Context(), true))
	defer w.stop()
	require.False(t, h.Held())

	// A delivery below the early flush threshold still reaches the ledger.
	h.OnDelivery(5)
	require.Eventually(t, func() bool {
		totals, err := ledger.Totals(t.Context(), scope, now)
		return err == nil && totals.BytesOut == 5 && totals.PublishOut == 1
	}, 2*time.Second, 5*time.Millisecond)
	totals, err := ledger.Totals(t.Context(), scope, previous)
	require.NoError(t, err)
	require.Equal(t, limit, totals.BytesOut)
}

func TestTenantWorkersRecoverStaleLedger(t *testing.T) {
	ledger, srv := workerLedger(t)
	limit := int64(100)
	h, err := tenant.New(mqtt.NamespaceScope{ID: "org", Generation: 1}, tenant.Options{
		Ledger: ledger, Allowance: monthlyAllowance(time.Now(), limit), MaxSyncAge: 100 * time.Millisecond,
	})
	require.NoError(t, err)
	w := tenantWorkers{
		hooks: []*tenant.Hook{h}, monthlyBytes: &limit, interval: 10 * time.Millisecond,
		timeout: time.Second, logger: slog.New(slog.DiscardHandler),
	}
	require.NoError(t, w.start(t.Context(), true))
	defer w.stop()
	srv.SetError("ERR offline")
	h.OnDelivery(37)
	require.Eventually(t, h.Held, 2*time.Second, 5*time.Millisecond)
	srv.SetError("")
	require.Eventually(t, func() bool {
		totals, err := ledger.Totals(t.Context(), h.Scope(), time.Now())
		return err == nil && !h.Held() && totals.BytesOut == 37 && totals.PublishOut == 1
	}, 2*time.Second, 5*time.Millisecond)
}

func TestTenantWorkersLogGuardWithoutLedger(t *testing.T) {
	h, err := tenant.New(mqtt.NamespaceScope{ID: "org", Generation: 1}, tenant.Options{
		Guardrails: &tenant.Guardrails{Mode: tenant.Observe, ImmediatePerSecond: 1, EventBuffer: 1},
	})
	require.NoError(t, err)
	var logs bytes.Buffer
	w := tenantWorkers{hooks: []*tenant.Hook{h}, logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	require.NoError(t, w.start(t.Context(), false))
	t.Cleanup(w.stop)
	d := h.AdmitPacket("private-principal", "device", packets.Publish, 12)
	require.Equal(t, mqtt.Allow, d.Action)
	require.Eventually(t, func() bool { return len(h.GuardEvents()) == 0 }, time.Second, time.Millisecond)
	w.stop()
	require.NotContains(t, logs.String(), "private-principal")
	var event map[string]any
	require.NoError(t, json.Unmarshal(logs.Bytes(), &event))
	require.Subset(t, event, map[string]any{
		"msg": "guard", "namespace": "org", "client": "device",
		"reason": tenant.ReasonFlood, "observed": float64(1), "limit": float64(1),
		"action": "disconnect", "retry": "1s", "mode": "observe",
	})
}
