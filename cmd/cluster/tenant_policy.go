// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
)

// One policy applies to the whole group. Each namespace gets its own hook,
// counters and ledger keys. Credentials stay in the separate namespace file.
type tenantPolicy struct {
	Limits     policyLimits
	Guardrails policyGuards
	Usage      struct {
		MonthlyBytesOut                       *int64 // nil is unlimited, zero holds all new publishes
		SyncInterval, SyncTimeout, MaxSyncAge policyDuration
	}

	opts    tenant.Options
	workers tenantWorkers
}

type policyLimits struct {
	MaxClients, MaxSessions                                            uint64
	MaxRetainedMessages, MaxRetainedBytes, MaxQueuedBytes              uint64
	MaxPacketBytes, MaxSessionExpiry                                   uint32
	ReceiveMaximum, MaxInflight                                        uint16
	TopicAliasMaximum                                                  *uint16
	NoInheritedPropertiesOnAck                                         bool
	MaxSubscriptions, PublishRatePerSecond, TenantPublishRatePerSecond int
}

// Preserve the hook's checks for burst sizes, paired thresholds and cooldown
// ordering. Only the representation of modes and durations differs in JSON.
type policyGuards struct {
	Mode                                                     string
	MaxDevices, EventBuffer                                  int
	ReportPerSecond, ImmediatePerSecond                      int
	SustainedPerSecond, ConsecutiveSeconds                   int
	ClientBytes, TenantBytes, ClientConnects, TenantConnects tenant.Rate
	SubscriptionChanges, TenantDeliveryBytes                 tenant.Rate
	MaxDeliveryWait, IdleTimeout, WriteTimeout               policyDuration
	Cooldowns                                                []policyDuration
	ResetAfter, StoreTimeout                                 policyDuration
}

type policyDuration time.Duration

func (d *policyDuration) UnmarshalText(text []byte) error {
	value, err := time.ParseDuration(string(text))
	if err != nil {
		return err
	}
	*d = policyDuration(value)
	return nil
}

func (g policyGuards) options() (*tenant.Guardrails, error) {
	var mode tenant.GuardMode
	switch g.Mode {
	case "", "off":
		g.Mode = ""
		if !reflect.ValueOf(g).IsZero() {
			return nil, errors.New("guardrail settings require mode observe or enforce")
		}
		return nil, nil
	case "observe":
		mode = tenant.Observe
	case "enforce":
		mode = tenant.Enforce
	default:
		return nil, errors.New("guardrails.mode must be off, observe or enforce")
	}
	guards := &tenant.Guardrails{
		Mode: mode, MaxDevices: g.MaxDevices, EventBuffer: g.EventBuffer,
		ReportPerSecond: g.ReportPerSecond, ImmediatePerSecond: g.ImmediatePerSecond,
		SustainedPerSecond: g.SustainedPerSecond, ConsecutiveSeconds: g.ConsecutiveSeconds,
		ClientBytes: g.ClientBytes, TenantBytes: g.TenantBytes,
		ClientConnects: g.ClientConnects, TenantConnects: g.TenantConnects,
		SubscriptionChanges: g.SubscriptionChanges, TenantDeliveryBytes: g.TenantDeliveryBytes,
		MaxDeliveryWait: time.Duration(g.MaxDeliveryWait), IdleTimeout: time.Duration(g.IdleTimeout),
		WriteTimeout: time.Duration(g.WriteTimeout), ResetAfter: time.Duration(g.ResetAfter),
		StoreTimeout: time.Duration(g.StoreTimeout),
	}
	for _, d := range g.Cooldowns {
		guards.Cooldowns = append(guards.Cooldowns, time.Duration(d))
	}
	return guards, nil
}

func loadTenantPolicy(cfg *config, logger *slog.Logger) (*tenantPolicy, error) {
	if cfg.TenantPolicyFile == "" {
		return nil, nil
	}
	// Never infer the number of slots from live membership, which would
	// grant extra burst credit during a partition or restart.
	name := cfg.NodeName
	sep := strings.LastIndexByte(name, '-')
	suffix := name[sep+1:]
	slot, err := strconv.Atoi(suffix)
	if sep < 1 || err != nil || strconv.Itoa(slot) != suffix || slot < 0 || slot >= cfg.TenantMembers {
		return nil, errors.New("tenant policy requires a node name ending in a valid StatefulSet ordinal")
	}
	p := new(tenantPolicy)
	p.Guardrails.Mode = "off"
	p.Usage.SyncInterval = policyDuration(5 * time.Second)
	p.Usage.SyncTimeout = policyDuration(2 * time.Second)
	p.Usage.MaxSyncAge = policyDuration(30 * time.Second)
	if err := readConfigFile(cfg.TenantPolicyFile, &p); err != nil {
		return nil, fmt.Errorf("tenant policy: %w", err)
	}
	if p == nil {
		return nil, errors.New("expected a tenant policy object")
	}
	g, err := p.Guardrails.options()
	if err != nil {
		return nil, err
	}
	u, l := p.Usage, p.Limits
	if u.SyncInterval <= 0 || u.SyncTimeout <= 0 || u.MaxSyncAge <= u.SyncInterval {
		return nil, errors.New("usage syncInterval and syncTimeout must be positive and maxSyncAge must exceed syncInterval")
	}
	if (u.MonthlyBytesOut != nil || len(p.Guardrails.Cooldowns) != 0) && cfg.TenantLedgerURL == "" && cfg.ValkeyURL == "" {
		return nil, errors.New("monthlyBytesOut and cooldowns require a shared Valkey ledger")
	}
	if cfg.ValkeyURL == "" && (l.MaxRetainedMessages != 0 || l.MaxRetainedBytes != 0 || l.MaxQueuedBytes != 0) {
		return nil, mqtt.ErrNamespaceStorage
	}
	p.opts = tenant.Options{
		MemberIndex: slot, Members: cfg.TenantMembers, Guardrails: g,
		MaxSubscriptions: l.MaxSubscriptions, PublishRatePerSecond: l.PublishRatePerSecond,
		TenantPublishRatePerSecond: l.TenantPublishRatePerSecond, MaxSyncAge: time.Duration(u.MaxSyncAge),
	}
	p.workers = tenantWorkers{
		interval: time.Duration(u.SyncInterval), timeout: time.Duration(u.SyncTimeout),
		monthlyBytes: u.MonthlyBytesOut, logger: logger,
	}
	return p, nil
}

// Protocol limits apply at the listener, including before authentication.
// MaxClients is a namespace limit and must never cap the entire listener.
func (l policyLimits) capabilities() *mqtt.Capabilities {
	c := mqtt.NewDefaultServerCapabilities()
	c.MaximumPacketSize = l.MaxPacketBytes
	if l.MaxSessionExpiry > 0 {
		c.MaximumSessionExpiryInterval = l.MaxSessionExpiry
	}
	if l.ReceiveMaximum > 0 {
		c.ReceiveMaximum = l.ReceiveMaximum
	}
	if l.MaxInflight > 0 {
		c.MaximumInflight = l.MaxInflight
	}
	if l.TopicAliasMaximum != nil {
		c.TopicAliasMaximum = *l.TopicAliasMaximum
	}
	c.Compatibilities.NoInheritedPropertiesOnAck = l.NoInheritedPropertiesOnAck
	return c
}

// A namespace Secret may further restrict a group ceiling, never relax it.
// Zero on either side means that side does not impose a limit.
func ceiling(group, local uint64) uint64 {
	if group == 0 || (local > 0 && local < group) {
		return local
	}
	return group
}

func (p *tenantPolicy) register(s *mqtt.Server, t tenantConfig, acl mqtt.NamespaceACL) (*mqtt.Namespace, error) {
	if p == nil {
		return s.RegisterNamespaceScope(t.NamespaceScope, acl, t.NamespaceLimits)
	}
	l := p.Limits
	t.MaxClients = ceiling(l.MaxClients, t.MaxClients)
	t.MaxSessions = ceiling(l.MaxSessions, t.MaxSessions)
	t.Storage.MaxRetainedMessages = ceiling(l.MaxRetainedMessages, t.Storage.MaxRetainedMessages)
	t.Storage.MaxRetainedBytes = ceiling(l.MaxRetainedBytes, t.Storage.MaxRetainedBytes)
	t.Storage.MaxQueuedBytes = ceiling(l.MaxQueuedBytes, t.Storage.MaxQueuedBytes)
	opts := p.opts
	if limit := p.Usage.MonthlyBytesOut; limit != nil {
		// Discovery and store setup can span the start of a new UTC month.
		opts.Allowance = monthlyAllowance(time.Now(), *limit)
	}
	ns, h, err := tenant.Register(s, t.NamespaceScope, acl, t.NamespaceLimits, opts)
	if err != nil {
		return nil, fmt.Errorf("register tenant %q: %w", t.ID, err)
	}
	p.workers.hooks = append(p.workers.hooks, h)
	return ns, nil
}
