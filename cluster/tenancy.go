// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"time"

	mqtt "github.com/dgduncan/mqtt/v3"
	"github.com/hashicorp/raft"
)

var (
	ErrNamespaceUnavailable = errors.New("namespace is missing, retired or suspended")
	ErrNamespaceConflict    = errors.New("namespace generation or limits differ")
	ErrNamespaceQuota       = errors.New("namespace connection or session limit reached")
)

// NamespaceServer identifies the only broker this coordinator may attach to.
func (c *Cluster) NamespaceServer() *mqtt.Server { return c.server }

// BindNamespace gives the broker a scoped hook. No listeners, workers, peer
// queues or Raft groups are allocated here. clusterCore is shared by all views.
func (c *Cluster) BindNamespace(n *mqtt.Namespace, server *mqtt.Server) mqtt.Hook {
	scope := n.Scope()
	v := &Cluster{opts: c.opts, server: server, log: server.Log, scope: scope, namespace: n,
		clusterCore: c.clusterCore, local: localRoutes{}, remote: newRemoteRoutes(),
		retained: make(map[string]retainEntry), sessions: &sessions{m: map[string]*session{}},
		registry: newRegistry()}
	c.inboundMu.Lock()
	c.viewsMu.Lock()
	c.views[scope] = v
	for node := range c.inbound {
		v.remote.setGeneration(node, c.remote.gen[node])
	}
	c.viewsMu.Unlock()
	c.inboundMu.Unlock()
	return v
}

func (c *Cluster) UnbindNamespace(n *mqtt.Namespace) {
	c.viewsMu.Lock()
	v := c.views[n.Scope()]
	delete(c.views, n.Scope())
	c.viewsMu.Unlock()
	if v != nil {
		v.broadcastRoute(v.wrapFrame(encodeFrame(frameRoutes, appendStrings(nil, nil))))
	}
}

func (c *Cluster) partition(scope mqtt.NamespaceScope) *Cluster {
	if c.tenants == nil {
		if scope == (mqtt.NamespaceScope{}) {
			return c
		}
		return nil
	}
	c.viewsMu.RLock()
	defer c.viewsMu.RUnlock()
	return c.views[scope]
}

func (c *Cluster) partitions() []*Cluster {
	if c.tenants == nil {
		return []*Cluster{c}
	}
	c.viewsMu.RLock()
	defer c.viewsMu.RUnlock()
	vs := make([]*Cluster, 0, len(c.views))
	for _, v := range c.views {
		vs = append(vs, v)
	}
	return vs
}

func (c *Cluster) clientPartition(cl *mqtt.Client) *Cluster {
	if n := cl.Identity().Namespace; n != nil {
		return c.partition(n.Scope())
	}
	if c.tenants != nil {
		return nil
	}
	return c
}

func (c *Cluster) allClients() []*mqtt.Client {
	if c.namespace != nil {
		return c.localClients()
	}
	var all []*mqtt.Client
	for _, v := range c.partitions() {
		for _, cl := range v.server.Clients.GetAll() {
			all = append(all, cl)
		}
	}
	return all
}

func (c *Cluster) localClients() []*mqtt.Client {
	clients := c.server.Clients.GetAll()
	out := make([]*mqtt.Client, 0, len(clients))
	for _, cl := range clients {
		out = append(out, cl)
	}
	return out
}

// NamespaceReady is false until this member has applied the matching Raft
// registration, including its limits. A stale credential mapping cannot
// admit a connection or publish through an old inline handle.
func (c *Cluster) NamespaceReady(scope mqtt.NamespaceScope) bool {
	if c.tenants == nil {
		return false
	}
	v := c.partition(scope)
	return v != nil && v.ready.Load() && !v.storeFailed.Load() && time.Since(c.lastContact()) <= c.opts.LeaseTimeout && c.tenants.active(scope, v.namespace.Limits()) && !c.stopping.Load()
}

func (c *Cluster) sessionRegistry() *registry {
	if c.namespace != nil {
		c.tenants.mu.RLock()
		defer c.tenants.mu.RUnlock()
		if t := c.tenants.state[c.scope.ID]; t != nil && t.Scope == c.scope {
			return t.registry
		}
	}
	return c.registry
}

// SetNamespaceSuspended commits a pause or resume. Pause retains sessions,
// refuses admissions and fences connected clients on every member.
func (c *Cluster) SetNamespaceSuspended(ctx context.Context, scope mqtt.NamespaceScope, paused bool) error {
	op := cmdResume
	if paused {
		op = cmdSuspend
	}
	return c.namespaceCommand(ctx, scope, op)
}

// DeleteNamespace commits an irreversible generation fence. A subsequently
// registered tenant with the same ID needs a higher generation.
func (c *Cluster) DeleteNamespace(ctx context.Context, scope mqtt.NamespaceScope) error {
	return c.namespaceCommand(ctx, scope, cmdRetire)
}

func (c *Cluster) namespaceCommand(ctx context.Context, scope mqtt.NamespaceScope, op byte) error {
	if c.tenants == nil || !scope.Valid() || c.raft == nil {
		return ErrNamespaceUnavailable
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, max(30*time.Second, c.leaseWait()+c.opts.ClaimTimeout))
		defer cancel()
	}
	// Capture voters before committing. A peer becoming unreachable during a
	// purge must not turn a partial acknowledgement into success.
	f := c.raft.GetConfiguration()
	if err := f.Error(); err != nil {
		return err
	}
	wait := map[string]bool{}
	for _, node := range f.Configuration().Servers {
		if node.Suffrage == raft.Voter {
			wait[string(node.ID)] = true
		}
	}
	if !c.observed(scope, op) {
		v := c.partition(scope)
		if v == nil {
			return ErrNamespaceUnavailable
		}
		if _, _, err := v.propose(ctx, frameLifecycle, []byte{op}, []byte{op}); err != nil {
			return err
		}
	}
	body := append(appendScope(nil, scope), op)
	for len(wait) > 0 {
		for name := range wait {
			if name == c.Name() {
				if c.observed(scope, op) {
					delete(wait, name)
				}
				continue
			}
			if addr := c.peerAddr(name); addr != "" {
				rpc, cancel := context.WithTimeout(ctx, c.opts.ClaimTimeout)
				reply, err := c.call(rpc, addr, frameBarrier, body)
				cancel()
				if err == nil && bytes.Equal(reply, body) {
					delete(wait, name)
				}
			}
		}
		if len(wait) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			return ErrNamespaceUnavailable
		case <-time.After(25 * time.Millisecond):
		}
	}
	return nil
}

// observed reports completed local cleanup, not just receipt of the log entry.
func (c *Cluster) observed(scope mqtt.NamespaceScope, op byte) bool {
	s, ok := c.tenants.status(scope)
	if !ok {
		return false
	}
	v := c.partition(scope)
	switch op {
	case cmdRetire:
		return s.Deleted && v == nil
	case cmdSuspend:
		return s.Suspended && !s.Deleted && (v == nil || !v.ready.Load() && v.allLocalClientsClosed())
	case cmdResume:
		return !s.Suspended && !s.Deleted && v != nil && v.ready.Load()
	}
	return false
}

func (c *Cluster) allLocalClientsClosed() bool {
	for _, cl := range c.server.Clients.GetAll() {
		if !cl.Net.Inline && !cl.Closed() {
			return false
		}
	}
	return true
}

func (c *Cluster) fenceNamespace() {
	for _, cl := range c.server.Clients.GetAll() {
		if !cl.Net.Inline && !cl.Closed() {
			// A paused namespace must close even a client that never reads.
			atomic.StoreUint32(&cl.Properties.Will.Flag, 0)
			_ = cl.Net.Conn.Close()
		}
	}
}

// The leader provisions only locally configured scopes. The FSM refuses
// implicit replacement, a retired incarnation, or conflicting limits.
func (c *Cluster) syncNamespaces() {
	if c.tenants == nil || !c.inContact() {
		return
	}
	verified := false
	for _, v := range c.partitions() {
		status, ok := c.tenants.status(v.scope)
		if !ok && c.raft.State() == raft.Leader {
			cmd := binary.AppendUvarint([]byte{cmdOpen}, v.namespace.Limits().MaxClients)
			cmd = binary.AppendUvarint(cmd, v.namespace.Limits().MaxSessions)
			ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
			_, err := v.applyLocal(ctx, cmd)
			cancel()
			if err != nil {
				continue
			}
			status, ok = c.tenants.status(v.scope)
		}
		if !ok {
			continue
		}
		if status.Deleted {
			if c.opts.StateStore != nil {
				ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
				err := c.opts.StateStore.purge(ctx, v.scope)
				cancel()
				if err != nil {
					v.recordStoreError(err)
					continue
				}
			}
			_ = v.namespace.Close()
			continue
		}
		if status.Suspended {
			v.ready.Store(false)
			v.fenceNamespace()
			continue
		}
		if v.recovered.Load() && v.storeFailed.Load() {
			v.ready.Store(false)
			v.fenceNamespace()
			if !v.retryCheckpoints() {
				continue
			}
		}
		if status.Limits != v.namespace.Limits() || v.ready.Load() {
			continue
		}
		// Before opening any scope, wait for voter membership, quorum contact
		// and local replay of the observed commit index (including retirements).
		if !verified {
			if c.checkRegistryReady(context.Background()) != nil {
				return
			}
			verified = true
		}
		if !c.tenants.active(v.scope, v.namespace.Limits()) {
			continue
		}
		if !v.recovered.Load() {
			if err := v.recoverNamespace(); err != nil {
				v.recordStoreError(err)
				continue
			}
			v.storeFailed.Store(false)
			v.recovered.Store(true)
		}
		v.ready.Store(true)
		// A late registration may have missed the other members' initial snapshots.
		c.peersMu.RLock()
		for _, p := range c.peers {
			if !p.send(v.wrapFrame(encodeFrame(frameSync, nil))) {
				p.resync()
			}
		}
		c.peersMu.RUnlock()
	}
}

func (c *Cluster) syncPeer(node string) {
	c.peersMu.RLock()
	p := c.peers[node]
	c.peersMu.RUnlock()
	if p == nil {
		return
	}
	if !p.send(c.routeSnapshot()) {
		p.resync()
		return
	}
	for _, b := range c.retainedSnapshot() {
		if !p.send(b) {
			p.resync()
			return
		}
	}
}

// Mark an offline session without relinquishing its ownership. Epoch matching
// makes late disconnects harmless after a successful takeover.
func (c *Cluster) offline(id string, epoch uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
	defer cancel()
	cmd := encodeConfirm(id, c.opts.NodeName, epoch)
	cmd[0] = cmdOffline
	if _, _, err := c.propose(ctx, frameOffline, cmd, cmd[1:]); err != nil {
		c.log.Warn("failed to mark session offline", "client", id, "error", err)
	}
}

func (c *Cluster) scopeAllowed() bool {
	return c.namespace == nil || c.NamespaceReady(c.scope)
}
