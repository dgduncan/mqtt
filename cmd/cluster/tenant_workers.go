// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
)

type tenantWorkers struct {
	hooks             []*tenant.Hook
	interval, timeout time.Duration
	monthlyBytes      *int64
	logger            *slog.Logger

	cancel context.CancelFunc
	wg     sync.WaitGroup
	slots  chan struct{}
}

func monthlyAllowance(at time.Time, limit int64) *tenant.Allowance {
	at = at.UTC()
	return &tenant.Allowance{
		PeriodStart:   time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC),
		Revision:      1,
		BytesOutLimit: limit,
	}
}

func (w *tenantWorkers) start(ctx context.Context, ledgerEnabled bool) error {
	if len(w.hooks) == 0 {
		return nil
	}
	if w.logger == nil {
		w.logger = slog.Default()
	}
	if ledgerEnabled {
		// Limit concurrent ledger calls even when every member's timers fire
		// together. Load existing group usage before accepting any clients.
		w.slots = make(chan struct{}, 8)
		for _, h := range w.hooks {
			if err := w.syncUsage(ctx, h); err != nil {
				return fmt.Errorf("initial usage sync for namespace %q: %w", h.Scope().ID, err)
			}
		}
	}

	// A termination signal starts draining. Keep metering until server.Close
	// has disconnected the last client and the caller invokes stop.
	run, cancel := context.WithCancel(context.WithoutCancel(ctx))
	w.cancel = cancel
	for _, h := range w.hooks {
		if ledgerEnabled || h.GuardEvents() != nil {
			w.wg.Go(func() { w.watch(run, h) })
		}
	}
	return nil
}

func (w *tenantWorkers) syncUsage(ctx context.Context, h *tenant.Hook) error {
	select {
	case w.slots <- struct{}{}:
		defer func() { <-w.slots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if w.monthlyBytes != nil {
		// Reapplying the same period and revision is idempotent. A new UTC
		// month stays held until its first successful ledger read.
		if err := h.SetAllowance(*monthlyAllowance(time.Now(), *w.monthlyBytes)); err != nil {
			return err
		}
	}
	// This checkpoint covers all pending requests, including the initial
	// notification from setting an allowance before the first sync.
	select {
	case <-h.FlushRequested():
	default:
	}
	syncCtx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	_, err := h.Sync(syncCtx)
	return err
}

func (w *tenantWorkers) watch(ctx context.Context, h *tenant.Hook) {
	var tick <-chan time.Time
	var flush <-chan struct{}
	if w.slots != nil {
		ticker := time.NewTicker(w.interval)
		defer ticker.Stop()
		tick, flush = ticker.C, h.FlushRequested()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-h.GuardEvents():
			w.logGuard(h.Scope().ID, e)
			continue
		case <-tick:
			flush = h.FlushRequested()
		case <-flush:
		}
		err := w.syncUsage(ctx, h)
		if err != nil && ctx.Err() == nil {
			w.logger.Warn("tenant usage sync failed", "namespace", h.Scope().ID, "error", err)
		}
		if err != nil || h.Held() {
			// Every denied publish can request a flush. Retry on the next
			// periodic tick instead of hammering the ledger while held.
			flush = nil
		}
	}
}

func (w *tenantWorkers) logGuard(namespace string, e tenant.GuardEvent) {
	modes := [...]string{tenant.Observe: "observe", tenant.Enforce: "enforce"}
	actions := [...]string{mqtt.Allow: "allow", mqtt.Reject: "reject", mqtt.Disconnect: "disconnect"}
	w.logger.Info("guard", "namespace", namespace, "client", e.ClientID,
		"reason", e.Decision.Reason, "observed", e.Observed, "limit", e.Limit,
		"action", actions[e.Decision.Action], "retry", e.Decision.RetryAfter.String(), "mode", modes[e.Mode])
}

func (w *tenantWorkers) stop() {
	if w.cancel == nil {
		return
	}
	w.cancel()
	w.cancel = nil
	w.wg.Wait()
	if w.slots == nil {
		return
	}
	// All tenants share a single shutdown budget, even if Valkey is down.
	ctx, cancel := context.WithTimeout(context.Background(), w.timeout)
	defer cancel()
	for _, h := range w.hooks {
		w.wg.Go(func() {
			if err := w.syncUsage(ctx, h); err != nil {
				w.logger.Warn("final tenant usage sync failed", "namespace", h.Scope().ID, "error", err)
			}
		})
	}
	w.wg.Wait()
}
