// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
)

const (
	defaultTombstoneTTL = time.Hour * 24
	retainedFlagDeleted = 1 << 0
)

// retainVersion orders changes to a topic's retained message across the cluster. A later
// time wins, with the node name breaking ties, so every node keeps the same message.
type retainVersion struct {
	Time int64  // unix nanoseconds, on the node where the change was published
	Node string // the node where the change was published
}

// after returns true if v is a later change than o.
func (v retainVersion) after(o retainVersion) bool {
	return v.Time > o.Time || v.Time == o.Time && v.Node > o.Node
}

// storedVersion is the version of a retained message with no recorded change, such as one
// loaded from storage or retained before the node joined the cluster.
func storedVersion(pk packets.Packet) retainVersion {
	return retainVersion{Time: pk.Created * int64(time.Second)}
}

// retainEntry records the latest change to a topic's retained message. Deletions are kept
// as tombstones, so an older copy of the message arriving later can't restore it.
type retainEntry struct {
	version retainVersion
	deleted bool
	at      time.Time // when a tombstone was recorded
}

// nextRetainTime returns a unix nanosecond time for a local change, later than any
// previous local change.
func nextRetainTime(clock *atomic.Int64) int64 {
	for {
		prev := clock.Load()
		next := max(time.Now().UnixNano(), prev+1)
		if clock.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// encodeRetained returns a retained message change frame. pk is the retained packet, or
// for a deletion, any packet with the topic name.
func encodeRetained(v retainVersion, deleted bool, pk packets.Packet) ([]byte, error) {
	b := binary.AppendVarint(nil, v.Time)
	b = appendString(b, v.Node)

	if deleted {
		b = append(b, retainedFlagDeleted, pk.ProtocolVersion)
		return encodeFrame(frameRetained, appendString(b, pk.TopicName)), nil
	}

	raw, err := encodePacket(pk)
	if err != nil {
		return nil, err
	}

	b = append(b, 0, pk.ProtocolVersion)
	return encodeFrame(frameRetained, append(b, encodePublish(pk, raw, nil)...)), nil
}

// decodeRetained decodes a retained message change frame body.
func decodeRetained(b []byte) (v retainVersion, deleted bool, pk packets.Packet, err error) {
	t, n := binary.Varint(b)
	if n <= 0 {
		return v, false, pk, ErrMalformedFrame
	}
	v.Time = t

	v.Node, b, err = readString(b[n:])
	if err != nil {
		return v, false, pk, err
	}

	if len(b) < 2 {
		return v, false, pk, ErrMalformedFrame
	}
	deleted = b[0]&retainedFlagDeleted > 0
	version := b[1]
	b = b[2:]

	if deleted {
		pk.FixedHeader = packets.FixedHeader{Type: packets.Publish, Retain: true}
		pk.TopicName, b, err = readString(b)
		if err == nil && len(b) > 0 {
			err = ErrMalformedFrame
		}
	} else {
		pk, _, err = decodePublish(b)
	}

	pk.ProtocolVersion = version // expiry of retained messages depends on the publisher's version
	return v, deleted, pk, err
}

// OnRetainMessage replicates a retained message published to this node.
func (c *Cluster) OnRetainMessage(cl *mqtt.Client, pk packets.Packet, r int64) {
	c.StoreRetained(pk)
}

// StoreRetained commits a limited write once, on its originating member.
// No replica or local subscriber can see a quota-refused value.
func (c *Cluster) StoreRetained(pk packets.Packet) bool {
	if strings.HasPrefix(pk.TopicName, mqtt.SysPrefix) {
		return true
	}

	c.retainMu.Lock()
	defer c.retainMu.Unlock()

	v := retainVersion{Time: nextRetainTime(&c.retainClock), Node: c.opts.NodeName}
	deleted := len(pk.Payload) == 0
	if c.storageLimits().RetainedLimited() {
		stored, err := c.commitRetained(v, pk, deleted, "retain")
		if errors.Is(err, ErrNamespaceQuota) {
			c.namespace.StorageRefused()
			return false
		}
		if err != nil {
			c.recordStoreError(err)
			return false
		}
		if !stored {
			return false
		}
	}
	c.noteRetained(pk.TopicName, v, deleted)
	// Limited namespaces install the committed packet here for the first
	// time. Other views reassert the value matching the recorded version.
	c.server.Topics.RetainMessage(pk.Copy(false))
	c.countRetained()
	if !c.storageLimits().RetainedLimited() {
		c.storeRetained(v, deleted, pk)
	}
	c.broadcastRetained(v, deleted, pk)
	return true
}

func (c *Cluster) broadcastRetained(v retainVersion, deleted bool, pk packets.Packet) {
	frame, err := encodeRetained(v, deleted, pk)
	if err != nil {
		c.log.Warn("failed to encode retained message", "error", err, "topic", pk.TopicName)
		return
	}

	c.peersMu.RLock()
	defer c.peersMu.RUnlock()
	for _, p := range c.peers {
		if p.send(c.wrapFrame(frame)) {
			c.metrics.retainedSent.Add(1)
		} else {
			c.metrics.linkResyncs.Add(1)
			p.resync() // the snapshot sent on reconnecting includes this change
		}
	}
}

// applyRetained applies a retained message change from another node, if it is later than
// the change this node has.
func (c *Cluster) applyRetained(v retainVersion, deleted bool, pk packets.Packet) bool {
	if strings.HasPrefix(pk.TopicName, mqtt.SysPrefix) || !mqtt.IsValidFilter(pk.TopicName, true) {
		return false
	}

	c.retainMu.Lock()
	defer c.retainMu.Unlock()

	cur, ok := c.retained[pk.TopicName]
	if c.storageLimits().RetainedLimited() && c.ready.Load() {
		// A delayed frame or a joining peer's snapshot cannot resurrect an
		// uncharged record. The origin already committed the version.
		db := c.opts.StateStore
		ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
		defer cancel()
		stamp, err := db.db.HGet(ctx, db.key(c.scope), "vr:"+pk.TopicName).Result()
		switch {
		case errors.Is(err, redis.Nil):
			c.forgetRetained(pk.TopicName)
			return deleted
		case err != nil:
			c.recordStoreError(err)
			return false
		case deleted || stamp != retainStamp(v):
			c.metrics.retainedIgnored.Add(1)
			return false
		}
		// The store may now contain a freshly created topic with an older
		// wall clock than the deleted value this peer last observed.
		ok = false
	} else if !ok {
		if existing, has := c.server.Topics.Retained.Get(pk.TopicName); has {
			cur, ok = retainEntry{version: storedVersion(existing)}, true
		}
	}

	if ok && !v.after(cur.version) {
		c.metrics.retainedIgnored.Add(1)
		return false
	}
	c.metrics.retainedApplied.Add(1)
	if v.Time > c.retainClock.Load() {
		c.retainClock.Store(v.Time)
	}

	c.noteRetained(pk.TopicName, v, deleted)
	if deleted {
		pk.Payload = nil
	}
	c.server.Topics.RetainMessage(pk)
	c.countRetained()
	if c.ready.Load() && !c.storageLimits().RetainedLimited() {
		c.storeRetained(v, deleted, pk)
	}
	return true
}

func retainStamp(v retainVersion) string { return fmt.Sprintf("%020d%s", v.Time, v.Node) }

// The shared version check replaces per-topic tombstones for limited views.
// All local index changes are serialized by retainMu.
func (c *Cluster) noteRetained(topic string, v retainVersion, deleted bool) {
	if deleted && c.storageLimits().RetainedLimited() {
		delete(c.retained, topic)
		return
	}
	c.retained[topic] = retainEntry{version: v, deleted: deleted, at: time.Now()}
}

func (c *Cluster) forgetRetained(topic string) {
	delete(c.retained, topic)
	c.server.Topics.RetainMessage(packets.Packet{TopicName: topic})
	c.countRetained()
}

// Reconcile missed deletes before advertising a snapshot or recovering
// from a store outage. Only inspect topics currently held on this member.
func (c *Cluster) reconcileRetained() error {
	if !c.storageLimits().RetainedLimited() || len(c.retained) == 0 {
		return nil
	}
	fields := make([]string, 0, len(c.retained))
	for topic := range c.retained {
		fields = append(fields, "vr:"+topic)
	}
	db := c.opts.StateStore
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	for len(fields) > 0 {
		n := min(len(fields), 128)
		versions, err := db.db.HMGet(ctx, db.key(c.scope), fields[:n]...).Result()
		if err != nil {
			return err
		}
		for i, v := range versions {
			topic := fields[i][3:]
			if v != retainStamp(c.retained[topic].version) {
				c.forgetRetained(topic)
			}
		}
		fields = fields[n:]
	}
	return nil
}

func (c *Cluster) commitRetained(v retainVersion, pk packets.Packet, deleted bool, op string) (bool, error) {
	l := c.storageLimits()
	var size int64
	if deleted {
		pk = packets.Packet{TopicName: pk.TopicName}
	} else {
		size = packetStorageBytes(pk)
	}
	cp := retainedCheckpoint{c.scope, v, deleted, pk}
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.WriteTimeout)
	defer cancel()
	return c.opts.StateStore.commit(ctx, c.scope, "r:"+pk.TopicName, retainStamp(v), op, cp, size, l.MaxRetainedBytes, l.MaxRetainedMessages)
}

// ExpireRetained rechecks the current packet under the replication lock.
// The version comparison prevents a late sweep from removing a newer write.
func (c *Cluster) ExpireRetained(topic string, now int64) {
	c.retainMu.Lock()
	defer c.retainMu.Unlock()
	pk, ok := c.server.Topics.Retained.Get(topic)
	entry, tracked := c.retained[topic]
	if !ok || !tracked || entry.deleted {
		return
	}
	maxAge := c.server.Options.Capabilities.MaximumMessageExpiryInterval
	if !(pk.ProtocolVersion == 5 && pk.Expiry > 0 && pk.Expiry < now || maxAge > 0 && now-pk.Created > maxAge) {
		return
	}
	applied, err := c.commitRetained(entry.version, pk, true, "expire")
	if err != nil {
		c.recordStoreError(err)
		return
	}
	c.forgetRetained(topic)
	if applied {
		c.broadcastRetained(entry.version, true, pk)
	}
}

// countRetained updates the server's retained message count. c.retainMu must be held.
func (c *Cluster) countRetained() {
	atomic.StoreInt64(&c.server.Info.Retained, int64(c.server.Topics.Retained.Len()))
}

// retainedSnapshot returns frames containing every retained message and tombstone.
func (c *Cluster) retainedSnapshot() [][]byte {
	c.retainMu.Lock()
	defer c.retainMu.Unlock()
	if err := c.reconcileRetained(); err != nil {
		c.recordStoreError(err)
		return nil
	}

	var frames [][]byte
	for topic, pk := range c.server.Topics.Retained.GetAll() {
		if strings.HasPrefix(topic, mqtt.SysPrefix) {
			continue
		}

		v := storedVersion(pk)
		if e, ok := c.retained[topic]; ok && !e.deleted {
			v = e.version
		}

		if frame, err := encodeRetained(v, false, pk); err == nil {
			frames = append(frames, c.wrapFrame(frame))
		}
	}

	for topic, e := range c.retained {
		if e.deleted {
			frame, _ := encodeRetained(e.version, true, packets.Packet{TopicName: topic})
			frames = append(frames, c.wrapFrame(frame))
		}
	}

	return frames
}

// expireTombstones forgets tombstones older than the tombstone ttl, and versions of
// retained messages which have expired.
func (c *Cluster) expireTombstones(now time.Time) {
	c.retainMu.Lock()
	defer c.retainMu.Unlock()
	for topic, e := range c.retained {
		if e.deleted {
			if now.Sub(e.at) > c.opts.RetainedTombstoneTTL {
				delete(c.retained, topic)
			}
			continue
		}

		if _, ok := c.server.Topics.Retained.Get(topic); !ok {
			delete(c.retained, topic)
		}
	}
}

// tombstoneLoop periodically expires tombstones.
func (c *Cluster) tombstoneLoop() {
	defer c.wg.Done()
	interval := min(c.opts.RetainedTombstoneTTL/10, time.Minute)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-c.done:
			return
		case now := <-t.C:
			for _, v := range c.partitions() {
				v.expireTombstones(now)
			}
		}
	}
}
