// SPDX-License-Identifier: MIT

package cluster

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	mqtt "github.com/dgduncan/mqtt/v3"
	"github.com/dgduncan/mqtt/v3/packets"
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
	for _, cl := range c.server.Clients.GetAll() {
		c.checkpoint(cl, false)
		if c.storeFailed.Load() {
			return false
		}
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

// checkpoint serializes mutations of one client's snapshot. Metadata is
// captured only during establishment, adoption and disconnect on its owner.
func (c *Cluster) checkpoint(cl *mqtt.Client, refresh bool) {
	if c.opts.StateStore == nil || c.namespace == nil || cl.Net.Inline || cl.IsTakenOver() {
		return
	}
	e := c.sessions.forClient(cl)
	if e == nil || e.epoch.Load() == 0 {
		return
	}
	e.persistMu.Lock()
	defer e.persistMu.Unlock()
	if c.sessions.forClient(cl) != e || cl.IsTakenOver() {
		return
	}
	if refresh {
		meta := cl.SessionMetadata()
		e.metadata = &meta
	}
	if e.metadata == nil {
		return
	}
	meta := *e.metadata
	if meta.ProtocolVersion == 5 && meta.Properties.SessionExpiryInterval == 0 || meta.ProtocolVersion < 5 && meta.Clean {
		return
	}
	state := sessionState{Scope: &c.scope, Client: meta}
	state.Subscriptions, state.Inflight = cl.SessionMessages()
	cp := sessionCheckpoint{Owner: owner{Node: c.Name(), Epoch: e.epoch.Load()}, State: state}
	if pk, ok := c.server.DelayedWill(cl.ID); ok {
		cp.State.DelayedWill = &pk
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	c.recordStoreError(c.opts.StateStore.write(ctx, c.scope, "s"+cl.ID, fmt.Sprintf("%020d", cp.Owner.Epoch), cp))
}

func (c *Cluster) removeCheckpoint(id string, epoch uint64) {
	if c.opts.StateStore == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	c.recordStoreError(c.opts.StateStore.write(ctx, c.scope, "s"+id, fmt.Sprintf("%020d", epoch), nil))
}

func (c *Cluster) OnQosPublish(cl *mqtt.Client, _ packets.Packet, _ int64, _ int) {
	c.checkpoint(cl, false)
}
func (c *Cluster) OnQosComplete(cl *mqtt.Client, _ packets.Packet) { c.checkpoint(cl, false) }
func (c *Cluster) OnQosDropped(cl *mqtt.Client, _ packets.Packet)  { c.checkpoint(cl, false) }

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
	raw, err := s.db.HGet(ctx, s.key(c.scope), "s"+id).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var cp sessionCheckpoint
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, err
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
			if cp.Scope != c.scope || "r"+cp.Packet.TopicName != pairs[i] || cp.Version.Time <= 0 || cp.Packet.TopicName == "" || !mqtt.IsValidFilter(cp.Packet.TopicName, true) {
				return ErrMalformedFrame
			}
			if cp.Packet.Expiry > 0 && cp.Packet.Expiry <= time.Now().Unix() {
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
