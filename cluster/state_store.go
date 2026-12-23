// SPDX-License-Identifier: MIT

package cluster

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/storage"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
	"github.com/hashicorp/raft"
)

// StateStore uses one Redis/Valkey pool per broker. Give each independent
// Raft group its own prefix. The caller closes the pool after the broker.
type StateStore struct {
	db     redis.UniversalClient
	prefix string
}

func NewStateStore(db redis.UniversalClient, prefix string) (*StateStore, error) {
	if db == nil || prefix == "" {
		return nil, errors.New("a shared store and a unique cluster prefix are required")
	}
	return &StateStore{db: db, prefix: prefix}, nil
}

func (s *StateStore) key(scope mqtt.NamespaceScope) string {
	return s.prefix + ":mqtt:v1:" + base64.RawURLEncoding.EncodeToString(appendScope(nil, scope))
}

// Compare fixed-width epochs or retained (time,node) versions without converting
// 64-bit integers to Lua numbers. A retired hash cannot be repopulated by a
// delayed write from an old owner.
var saveState = redis.NewScript(`
if redis.call('HEXISTS',KEYS[1],'retired') == 1 then return 0 end
local v='v'..ARGV[1]
local old=redis.call('HGET',KEYS[1],v)
if old and old>ARGV[2] then return 0 end
if ARGV[3]=='' then
  redis.call('HDEL',KEYS[1],ARGV[1],v)
else
  redis.call('HSET',KEYS[1],v,ARGV[2],ARGV[1],ARGV[3])
end
return 1`)

func (s *StateStore) write(ctx context.Context, scope mqtt.NamespaceScope, field, version string, value any) error {
	var data []byte
	var err error
	if value != nil {
		data, err = json.Marshal(value)
		if err != nil {
			return err
		}
	}
	return saveState.Run(ctx, s.db, []string{s.key(scope)}, field, version, string(data)).Err()
}

func (s *StateStore) purge(ctx context.Context, scope mqtt.NamespaceScope) error {
	key := s.key(scope)
	_, err := s.db.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, key)
		p.HSet(ctx, key, "retired", 1)
		return nil
	})
	return err
}

type sessionCheckpoint struct {
	Owner owner        `json:"owner"`
	State sessionState `json:"state"`
}
type retainedCheckpoint struct {
	Scope   mqtt.NamespaceScope
	Version retainVersion
	Deleted bool
	Packet  packets.Packet
}

func (c *Cluster) recordStoreError(err error) {
	if err == nil {
		return
	}
	c.storeFailed.Store(true)
	c.log.Error("namespace checkpoint failed", "error", err)
}

// After a storage outage, retry the current state before exposing the view
// again. Sessions already released in Raft cannot be restored from old data.
func (c *Cluster) retryCheckpoints() bool {
	if c.opts.StateStore == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	if err := c.opts.StateStore.db.Ping(ctx).Err(); err != nil {
		return false
	}
	c.storeFailed.Store(false)
	c.pendingReleases.Range(func(k, v any) bool {
		id, epoch := k.(string), v.(uint64)
		if c.removeCheckpoint(id, epoch) {
			go c.release(id, epoch)
		}
		return !c.storeFailed.Load()
	})
	for _, cl := range c.server.Clients.GetAll() {
		c.saveCheckpoint(cl, false, true)
		if c.storeFailed.Load() {
			return false
		}
	}
	if c.storageLimits().RetainedLimited() {
		// A lost response may have committed the value without installing
		// it locally. The shared version is authoritative on retry.
		if err := c.recoverRetained(ctx); err != nil {
			c.recordStoreError(err)
		}
		return !c.storeFailed.Load()
	}
	c.retainMu.Lock()
	defer c.retainMu.Unlock()
	for topic, entry := range c.retained {
		pk, ok := c.server.Topics.Retained.Get(topic)
		if !ok {
			pk = packets.Packet{TopicName: topic}
		}
		c.storeRetained(entry.version, entry.deleted || !ok, pk)
		if c.storeFailed.Load() {
			return false
		}
	}
	return !c.storeFailed.Load()
}

// The session index can change while waiting for an in-progress write.
// Only the current owner may change persistent state or its in-memory queue.
func (c *Cluster) lockSession(cl *mqtt.Client) *session {
	if c.opts.StateStore == nil || c.namespace == nil || cl.Net.Inline || cl.IsTakenOver() {
		return nil
	}
	e := c.sessions.forClient(cl)
	if e == nil || e.epoch.Load() == 0 {
		return nil
	}
	e.persistMu.Lock()
	if c.sessions.forClient(cl) != e || cl.IsTakenOver() {
		e.persistMu.Unlock()
		return nil
	}
	return e
}

func transientSession(meta *storage.Client) bool {
	return meta.ProtocolVersion == 5 && meta.Properties.SessionExpiryInterval == 0 || meta.ProtocolVersion < 5 && meta.Clean
}

func (c *Cluster) checkpoint(cl *mqtt.Client, refresh bool) {
	c.saveCheckpoint(cl, refresh, false)
}

// Rebuild the list only on initial ownership and when reconciling an
// ambiguous store response. Ordinary metadata writes do not read inflight.
func (c *Cluster) saveCheckpoint(cl *mqtt.Client, refresh, repair bool) {
	e := c.lockSession(cl)
	if e == nil {
		return
	}
	defer e.persistMu.Unlock()
	if refresh {
		meta := cl.SessionMetadata()
		e.metadata = &meta
	}
	if e.metadata == nil {
		return
	}
	transient := transientSession(e.metadata)
	limit := c.storageLimits().MaxQueuedBytes
	if transient && limit == 0 {
		return
	}
	state := sessionState{Scope: &c.scope, Client: *e.metadata}
	op := "meta"
	if !e.stored {
		op = "claim"
	} else if repair {
		op = "repair"
	}
	if limit == 0 || op != "meta" {
		state.Subscriptions, state.Inflight = cl.SessionMessages()
	} else {
		if transient {
			return
		}
		state.Subscriptions = cl.SessionSubscriptions()
	}
	cp := sessionCheckpoint{Owner: owner{Node: c.Name(), Epoch: e.epoch.Load()}, State: state}
	if pk, ok := c.server.DelayedWill(cl.ID); ok {
		cp.State.DelayedWill = &pk
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	if limit == 0 {
		c.recordStoreError(c.opts.StateStore.write(ctx, c.scope, "s"+cl.ID, fmt.Sprintf("%020d", cp.Owner.Epoch), cp))
		return
	}
	ok, err := c.opts.StateStore.saveQueue(ctx, c.scope, cp, limit, op, transient)
	if err != nil {
		c.recordStoreError(err)
		return
	}
	if ok {
		e.stored = true
	}
}

// StoreInflight commits only the proposed packet before it can be replayed.
// After a refusal the next attempt checks capacity without sending a payload.
// Successful probes still require the normal atomic compare-and-write.
func (c *Cluster) StoreInflight(cl *mqtt.Client, pk packets.Packet, pending bool) (added, allowed bool) {
	e := c.lockSession(cl)
	if e == nil {
		return
	}
	defer e.persistMu.Unlock()
	if !e.stored || e.metadata == nil {
		return
	}
	m := cl.InflightMessage(pk)
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	ok, err := c.opts.StateStore.putPacket(ctx, c.scope, e.epoch.Load(), c.storageLimits().MaxQueuedBytes, &m, transientSession(e.metadata), e.queueFull)
	if errors.Is(err, ErrNamespaceQuota) {
		e.queueFull = true
		c.namespace.StorageRefused()
		return
	}
	if err != nil {
		c.recordStoreError(err)
		return
	}
	if !ok {
		return
	}
	e.queueFull = false
	if pending {
		return cl.State.Inflight.SetPending(pk), true
	}
	return cl.State.Inflight.Set(pk), true
}

func (c *Cluster) completeInflight(cl *mqtt.Client, pid uint16) {
	if c.storageLimits().MaxQueuedBytes == 0 {
		c.checkpoint(cl, false)
		return
	}
	e := c.lockSession(cl)
	if e == nil {
		return
	}
	defer e.persistMu.Unlock()
	if !e.stored {
		return
	}
	// Completion hooks run after deletion from memory. A delayed hook for
	// an old use of this packet ID cannot delete a newly admitted packet.
	if _, present := cl.State.Inflight.Get(pid); present {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	_, err := c.opts.StateStore.removePacket(ctx, c.scope, cl.ID, e.epoch.Load(), pid)
	c.recordStoreError(err)
}

func (c *Cluster) removeCheckpoint(id string, epoch uint64) bool {
	if c.opts.StateStore == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	if limit := c.storageLimits().MaxQueuedBytes; limit != 0 {
		_, err := c.opts.StateStore.runQueue(ctx, c.scope, saveSession, "s"+id, fmt.Sprintf("%020d", epoch), "release", limit, "")
		if err != nil {
			// Keep the Raft owner until removal succeeds, so a broker
			// restart can still find the debt of an expired session.
			c.pendingReleases.Store(id, epoch)
			c.recordStoreError(err)
		} else {
			c.pendingReleases.CompareAndDelete(id, epoch)
		}
		return err == nil
	}
	c.recordStoreError(c.opts.StateStore.write(ctx, c.scope, "s"+id, fmt.Sprintf("%020d", epoch), nil))
	return true
}

func (c *Cluster) OnQosPublish(cl *mqtt.Client, _ packets.Packet, _ int64, _ int) {
	// Capped packets were already committed by StoreInflight.
	if c.storageLimits().MaxQueuedBytes == 0 {
		c.checkpoint(cl, false)
	}
}

func (c *Cluster) OnQosComplete(cl *mqtt.Client, pk packets.Packet) {
	c.completeInflight(cl, pk.PacketID)
}

func (c *Cluster) OnQosDropped(cl *mqtt.Client, pk packets.Packet) {
	c.completeInflight(cl, pk.PacketID)
}

func (c *Cluster) storeRetained(v retainVersion, deleted bool, pk packets.Packet) {
	if c.opts.StateStore == nil || c.namespace == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	cp := retainedCheckpoint{c.scope, v, deleted, pk}
	stamp := fmt.Sprintf("%020d%s", v.Time, v.Node)
	c.recordStoreError(c.opts.StateStore.write(ctx, c.scope, "r"+pk.TopicName, stamp, cp))
}

func (c *Cluster) readCheckpoint(ctx context.Context, id string, o owner) (*sessionCheckpoint, error) {
	s := c.opts.StateStore
	if s == nil {
		return nil, nil
	}
	var cp sessionCheckpoint
	if c.storageLimits().MaxQueuedBytes > 0 {
		snapshot, err := s.loadQueue(ctx, c.scope, id, o.Epoch)
		if err != nil || snapshot == nil {
			return nil, err
		}
		cp = *snapshot
	} else {
		raw, err := s.db.HGet(ctx, s.key(c.scope), "s"+id).Bytes()
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &cp); err != nil {
			return nil, err
		}
	}
	if !c.validSession(id, &cp.State) {
		return nil, ErrMalformedFrame
	}
	if cp.Owner != o {
		return nil, nil
	}
	cl := cp.State.Client
	ttl := c.server.Options.Capabilities.MaximumSessionExpiryInterval
	if cl.ProtocolVersion == 5 {
		ttl = min(ttl, cl.Properties.SessionExpiryInterval)
	}
	if cl.Disconnected > 0 && cl.Disconnected+int64(ttl) <= time.Now().Unix() {
		return nil, nil
	}
	return &cp, nil
}

// Restore retained records in bounded pages. Each persisted record and hash
// field must agree with the requested scope and topic before installation.
func (c *Cluster) recoverRetained(ctx context.Context) error {
	s := c.opts.StateStore
	prefix := "r"
	if c.storageLimits().RetainedLimited() {
		prefix = "r:"
		c.retainMu.Lock()
		err := c.reconcileRetained()
		c.retainMu.Unlock()
		if err != nil {
			return err
		}
	}
	var cursor uint64
	for {
		pairs, next, err := s.db.HScan(ctx, s.key(c.scope), cursor, "r*", 128).Result()
		if err != nil {
			return err
		}
		for i := 0; i < len(pairs); i += 2 {
			if pairs[i] == "retired" {
				return ErrNamespaceUnavailable
			}
			var cp retainedCheckpoint
			if err := json.Unmarshal([]byte(pairs[i+1]), &cp); err != nil {
				return err
			}
			if cp.Scope != c.scope || prefix+cp.Packet.TopicName != pairs[i] || cp.Version.Time <= 0 || cp.Packet.TopicName == "" || !mqtt.IsValidFilter(cp.Packet.TopicName, true) {
				return ErrMalformedFrame
			}
			if !cp.Deleted && cp.Packet.Expiry > 0 && cp.Packet.Expiry <= time.Now().Unix() {
				if c.storageLimits().RetainedLimited() {
					if _, err := c.commitRetained(cp.Version, cp.Packet, true, "expire"); err != nil {
						return err
					}
				}
				cp.Deleted = true
			}
			c.applyRetained(cp.Version, cp.Deleted, cp.Packet)
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}

// Only the owner confirmed by the live quorum may recreate a routable session.
// The stored ownership epoch also has to match the replicated registry.
func (c *Cluster) recoverNamespace() error {
	if c.opts.StateStore != nil {
		ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
		err := c.recoverRetained(ctx)
		cancel()
		if err != nil {
			return err
		}
	}
	r := c.sessionRegistry()
	r.mu.RLock()
	own := make(map[string]owner)
	for id, o := range r.owners {
		if o.Node == c.Name() {
			own[id] = o
		}
	}
	r.mu.RUnlock()
	for id, o := range own {
		if c.sessions.get(id) != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
		cp, err := c.readCheckpoint(ctx, id, o)
		if err != nil {
			cancel()
			return err
		}
		current, err := c.confirm(ctx, id, o.Epoch)
		cancel()
		if err != nil {
			return err
		}
		if !current {
			continue
		}
		if cp == nil {
			if c.storageLimits().MaxQueuedBytes > 0 && !c.removeCheckpoint(id, o.Epoch) {
				return ErrNamespaceUnavailable
			}
			c.release(id, o.Epoch)
			continue
		}
		e, ok := c.sessions.startIfAbsent(id)
		if !ok {
			continue
		}
		if err := c.installCheckpoint(id, e, o.Epoch, cp); err != nil {
			return err
		}
		c.offline(id, o.Epoch)
	}
	return nil
}

func (c *Cluster) installCheckpoint(id string, e *session, epoch uint64, cp *sessionCheckpoint) error {
	defer e.markReady()
	e.setEpoch(epoch)
	st := cp.State
	cl, err := c.server.RestoreSession(st.Client, st.Subscriptions, st.Inflight)
	if err != nil {
		c.sessions.remove(id, e)
		return err
	}
	if st.DelayedWill != nil {
		if err := c.server.RestoreDelayedWill(cl, *st.DelayedWill); err != nil {
			c.sessions.remove(id, e)
			return err
		}
	}
	c.sessions.setClient(id, e, cl)
	c.checkpoint(cl, true)
	return nil
}

// recoverDeparted runs on the leader. Wait a full lease after a member has
// left both gossip and the voter set. Otherwise a brief partition could
// strand an online quota slot or cause a second owner to start delivery.
func (c *Cluster) recoverDeparted() {
	if c.tenants == nil || c.raft.State() != raft.Leader || c.draining.Load() {
		c.missingSince = nil
		return
	}
	f := c.raft.GetConfiguration()
	if f.Error() != nil {
		return
	}
	present := map[string]bool{c.Name(): true}
	for name := range c.memberSnapshot() {
		present[name] = true
	}
	for _, srv := range f.Configuration().Servers {
		present[string(srv.ID)] = true
	}
	missing := make(map[string]time.Time)
	now := time.Now()
	for _, v := range c.partitions() {
		if !v.scopeAllowed() || v.localDrain.Load() {
			continue
		}
		absent := map[string]owner{}
		r := v.sessionRegistry()
		r.mu.RLock()
		for id, o := range r.owners {
			if present[o.Node] {
				continue
			}
			since, ok := c.missingSince[o.Node]
			if !ok {
				since = now
			}
			missing[o.Node] = since
			if now.Sub(since) >= c.leaseWait() && len(absent) < 64 {
				absent[id] = o
			}
		}
		r.mu.RUnlock()
		for id, o := range absent {
			if c.stopping.Load() || c.raft.State() != raft.Leader {
				return
			}
			if err := v.recoverDepartedSession(id, o); err != nil {
				v.log.Warn("could not recover departed session", "client", id, "error", err)
				break
			}
		}
	}
	c.missingSince = missing
}

func (c *Cluster) recoverDepartedSession(id string, prev owner) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
	defer cancel()
	cp, err := c.readCheckpoint(ctx, id, prev)
	if err != nil {
		return err
	}
	if cp == nil {
		released, err := c.applyLocal(ctx, encodeRelease(id, prev.Node, prev.Epoch))
		if released == true {
			c.removeCheckpoint(id, prev.Epoch)
		}
		return err
	}
	e, ok := c.sessions.startIfAbsent(id)
	if !ok {
		return nil
	}
	body := appendString([]byte{cmdRecover}, id)
	body = appendString(body, c.Name())
	res, err := c.applyLocal(ctx, appendOwner(body, prev))
	claim, ok := res.(claimResult)
	if err != nil || !ok || claim.Epoch == 0 {
		e.markReady()
		c.sessions.remove(id, e)
		return err
	}
	if err := c.installCheckpoint(id, e, claim.Epoch, cp); err != nil {
		return err
	}
	c.metrics.sessionsTakenOver.Add(1)
	return nil
}
