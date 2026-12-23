// SPDX-License-Identifier: MIT

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unsafe"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/storage"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
)

// StorageUsage counts logical records, regardless of the number of replicas.
type StorageUsage struct {
	RetainedMessages, RetainedBytes, QueuedBytes int64
}

// StorageUsage reads all configured storage counters in one snapshot.
// Unmetered resources have zero counters.
func (s *StateStore) StorageUsage(ctx context.Context, scope mqtt.NamespaceScope) (StorageUsage, error) {
	var u StorageUsage
	if !scope.Valid() {
		return u, mqtt.ErrNamespaceInvalid
	}
	values, err := s.db.HMGet(ctx, s.key(scope), ":topics", ":retained", ":queued").Result()
	if err != nil {
		return u, err
	}
	for i, dst := range []*int64{&u.RetainedMessages, &u.RetainedBytes, &u.QueuedBytes} {
		if values[i] == nil {
			continue
		}
		n, err := strconv.ParseInt(fmt.Sprint(values[i]), 10, 64)
		if err != nil || n < 0 {
			return StorageUsage{}, errors.New("invalid namespace storage counter")
		}
		*dst = n
	}
	return u, nil
}

// The storage charge includes the in-memory packet, serialization overhead,
// escaped strings and MQTT properties. It is independent of traffic metering.
func packetStorageBytes(pk packets.Packet) int64 {
	p := pk.Properties
	n := int64(unsafe.Sizeof(pk)) + 256 + 2*int64(len(pk.Payload)) + 18*int64(len(pk.TopicName)) + 12*int64(len(pk.Origin)) +
		2*int64(len(p.CorrelationData)+len(p.AuthenticationData)) +
		6*int64(len(p.ContentType)+len(p.ResponseTopic)+len(p.AssignedClientID)+len(p.AuthenticationMethod)+len(p.ResponseInfo)+len(p.ServerReference)+len(p.ReasonString)) +
		16*int64(len(p.SubscriptionIdentifier))
	for _, u := range p.User {
		n += 64 + 6*int64(len(u.Key)+len(u.Val))
	}
	return n
}

// Price the stable checkpoint representation on both sides of a handoff.
// Do not deep-copy the queued payload just to measure it.
func queuedBytes(m *storage.Message) int64 {
	p := m.Properties
	return 12*int64(len(m.Client)) + packetStorageBytes(packets.Packet{Origin: m.Origin, TopicName: m.TopicName, Payload: m.Payload,
		Properties: packets.Properties{CorrelationData: p.CorrelationData, SubscriptionIdentifier: p.SubscriptionIdentifier,
			User: p.User, ContentType: p.ContentType, ResponseTopic: p.ResponseTopic}})
}

// The record, its charge and the namespace totals live in one existing
// generation-scoped hash. Compare versions as strings, never Lua numbers.
// Retained expiry compares the observed version so a late sweep cannot
// free the bytes of a concurrent replacement.
var saveLimited = redis.NewScript(`
local k, field, version, data, op = KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local size, maxBytes, maxTopics = tonumber(ARGV[5]), tonumber(ARGV[6]), tonumber(ARGV[7])
if redis.call('HEXISTS',k,'retired') == 1 then return 0 end
local vf, bf = 'v'..field, 'b'..field
local prev = redis.call('HGET',k,vf)
if prev and prev > version then return 0 end
if op=='expire' and prev~=version then return 0 end
if op=='retain' and prev==version then
  if redis.call('HGET',k,field)==data then return 1 end
  return 0
end
local old = tonumber(redis.call('HGET',k,bf) or '0')
local metric = ':retained'
local bytes = tonumber(redis.call('HGET',k,metric) or '0') - old
if bytes<0 then return redis.error_reply('invalid storage accounting') end
if maxBytes>0 and size>maxBytes-bytes and size>old then return -1 end
if old==0 and size==0 then return 0 end
local count = tonumber(redis.call('HGET',k,':topics') or '0')
if old==0 and size>0 then count=count+1 end
if old>0 and size==0 then count=count-1 end
if maxTopics>0 and count>maxTopics then return -1 end
redis.call('HSET',k,':topics',string.format('%.0f',count))
redis.call('HSET',k,metric,string.format('%.0f',bytes+size))
if size==0 then
  redis.call('HDEL',k,bf,field,vf)
else
  redis.call('HSET',k,bf,ARGV[5],vf,version,field,data)
end
return 1`)

func (s *StateStore) commit(ctx context.Context, scope mqtt.NamespaceScope, field, version, op string, value any, size int64, maxBytes, maxTopics uint64) (bool, error) {
	var data []byte
	var err error
	if value != nil {
		data, err = json.Marshal(value)
		if err != nil {
			return false, err
		}
	}
	n, err := saveLimited.Run(ctx, s.db, []string{s.key(scope)}, field, version, string(data), op, size, maxBytes, maxTopics).Int64()
	if err != nil {
		return false, err
	}
	if n < 0 {
		return false, ErrNamespaceQuota
	}
	return n == 1, nil
}

func (c *Cluster) storageLimits() mqtt.StorageLimits {
	if c.namespace == nil {
		return mqtt.StorageLimits{}
	}
	return c.namespace.Limits().Storage
}
