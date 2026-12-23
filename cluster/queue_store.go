// SPDX-License-Identifier: MIT

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/storage"
	"github.com/go-redis/redis/v8"
)

// Keep every field in the generation hash so retirement can atomically fence
// and purge all sessions. The packet ID precedes the variable-length client
// ID. Packet zero is the sentinel for a doubly linked list in admission order.
// Replacing a QoS 2 PUBLISH with PUBREL keeps its position. Arbitrary expiry,
// out-of-order ACK and packet ID wrap require no scan or renumbering.
const queueFields = `
local k, f, epoch, op = KEYS[1], ARGV[1], ARGV[2], ARGV[3]
local vf, bf = 'v'..f, 'b'..f
local owner = redis.call('HGET',k,vf)
local function field(kind,id) return 'q'..kind..id..':'..f end
local function get(kind,id) return redis.call('HGET',k,field(kind,id)) end
local function link(a,b)
  redis.call('HSET',k,field('n',a),b,field('p',b),a)
end
local function erase(id)
  redis.call('HDEL',k,field('p',id),field('n',id),field('b',id),field('d',id))
end
local function append(id)
  local tail=get('p','0') or '0'
  link(tail,id)
  link(id,'0')
end
local function save(id,size,data)
  redis.call('HSET',k,field('b',id),size)
  if data~='' then redis.call('HSET',k,field('d',id),data) end
end
local function charge(delta)
  if delta~=0 then
    redis.call('HINCRBY',k,':queued',delta)
    redis.call('HINCRBY',k,bf,delta)
  end
end
`

// Only a claim can install a new owner. Even a late duplicate delete must
// match the current epoch. A probe is just an optimization after a refusal.
// The actual write always rechecks the budget in the same script.
var mutatePacket = redis.NewScript(queueFields + `
if owner~=epoch or redis.call('HEXISTS',k,'retired')==1 then return 0 end
local id, size, cap = ARGV[4], tonumber(ARGV[5]), tonumber(ARGV[6])
local old=tonumber(get('b',id) or '0')
local delta=size-old
if delta>0 and delta>cap-tonumber(redis.call('HGET',k,':queued') or '0') then return -1 end
if op=='probe' then return 1 end
if op=='remove' then
  if old==0 then return 1 end
  local prev, nextId = get('p',id),get('n',id)
  if not prev or not nextId then return redis.error_reply('broken queue links') end
  if prev=='0' and nextId=='0' then erase('0') else link(prev,nextId) end
  erase(id)
else
  if old==0 then append(id) end
  save(id,ARGV[5],ARGV[7])
end
charge(delta)
return 1`)

// Metadata changes (including disconnect and subscription changes) never
// touch the list. Only ownership changes, release and outage repair replace
// an entire queue. Check every input before changing any fields.
var saveSession = redis.NewScript(queueFields + `
if redis.call('HEXISTS',k,'retired')==1 or (owner and owner>epoch) then return 0 end
if op=='meta' then
  if owner~=epoch then return 0 end
  if ARGV[5]~='' then redis.call('HSET',k,f,ARGV[5]) end
  return 1
end
if op=='repair' and owner~=epoch then return 0 end
local old=tonumber(redis.call('HGET',k,bf) or '0')
local total=tonumber(redis.call('HGET',k,':queued') or '0')
local size=0
for i=6,#ARGV,3 do size=size+tonumber(ARGV[i+1]) end
if total<old then return redis.error_reply('invalid queue accounting') end
if size>old and size>tonumber(ARGV[4])-(total-old) then return -1 end
local id=get('n','0')
while id and id~='0' do
  local nextId=get('n',id)
  erase(id)
  id=nextId
end
erase('0')
charge(size-old)
if op=='release' then
  redis.call('HDEL',k,vf,bf,f)
  return 1
end
redis.call('HSET',k,vf,epoch)
if ARGV[5]=='' then redis.call('HDEL',k,f) else redis.call('HSET',k,f,ARGV[5]) end
for i=6,#ARGV,3 do
  append(ARGV[i])
  save(ARGV[i],ARGV[i+1],ARGV[i+2])
end
return 1`)

// Return a consistent snapshot. It cannot straddle a concurrent handoff,
// ACK, or expiry. Old checkpoints have an embedded inflight list instead.
var loadSession = redis.NewScript(queueFields + `
if owner~=epoch or redis.call('HEXISTS',k,'retired')==1 then return {} end
local meta=redis.call('HGET',k,f)
if not meta then return {} end
local result={meta,redis.call('HGET',k,bf) or '0'}
local prev='0'
local id=get('n','0') or '0'
while id~='0' do
  local data=get('d',id)
  if not data or get('p',id)~=prev then return redis.error_reply('broken queue record') end
  result[#result+1]=id
  result[#result+1]=data
  prev,id=id,get('n',id)
  if not id then return redis.error_reply('broken queue links') end
end
if prev~=(get('p','0') or '0') then return redis.error_reply('broken queue tail') end
return result`)

func (s *StateStore) runQueue(ctx context.Context, scope mqtt.NamespaceScope, script *redis.Script, args ...any) (bool, error) {
	n, err := script.Run(ctx, s.db, []string{s.key(scope)}, args...).Int64()
	if err != nil {
		return false, err
	}
	if n < 0 {
		return false, ErrNamespaceQuota
	}
	return n == 1, nil
}

func queueData(value any, transient bool) (string, error) {
	if transient {
		return "", nil
	}
	b, err := json.Marshal(value)
	return string(b), err
}

// Keep the same per-session byte field as the original snapshot format.
// The first claim after an upgrade converts that snapshot without charging
// it twice. Clean clients store only links and charges.
func (s *StateStore) saveQueue(ctx context.Context, scope mqtt.NamespaceScope, cp sessionCheckpoint, limit uint64, op string, transient bool) (bool, error) {
	messages := cp.State.Inflight
	cp.State.Inflight = nil
	data, err := queueData(cp, transient)
	if err != nil {
		return false, err
	}
	args := make([]any, 0, 5+3*len(messages))
	args = append(args, "s"+cp.State.Client.ID, fmt.Sprintf("%020d", cp.Owner.Epoch), op, limit, data)
	seen := make(map[uint16]bool, len(messages))
	for i := range messages {
		m := &messages[i]
		if m.Client != cp.State.Client.ID || m.PacketID == 0 || seen[m.PacketID] {
			return false, ErrMalformedFrame
		}
		seen[m.PacketID] = true
		raw, err := queueData(m, transient)
		if err != nil {
			return false, err
		}
		args = append(args, m.PacketID, queuedBytes(m), raw)
	}
	return s.runQueue(ctx, scope, saveSession, args...)
}

func (s *StateStore) putPacket(ctx context.Context, scope mqtt.NamespaceScope, epoch, limit uint64, m *storage.Message, transient, probe bool) (bool, error) {
	if m.PacketID == 0 {
		return false, ErrMalformedFrame
	}
	field, version := "s"+m.Client, fmt.Sprintf("%020d", epoch)
	size := queuedBytes(m)
	if probe {
		ok, err := s.runQueue(ctx, scope, mutatePacket, field, version, "probe", m.PacketID, size, limit)
		if !ok || err != nil {
			return false, err
		}
	}
	raw, err := queueData(m, transient)
	if err != nil {
		return false, err
	}
	return s.runQueue(ctx, scope, mutatePacket, field, version, "put", m.PacketID, size, limit, raw)
}

func (s *StateStore) removePacket(ctx context.Context, scope mqtt.NamespaceScope, id string, epoch uint64, pid uint16) (bool, error) {
	if pid == 0 {
		return false, ErrMalformedFrame
	}
	return s.runQueue(ctx, scope, mutatePacket, "s"+id, fmt.Sprintf("%020d", epoch), "remove", pid, 0, 0)
}

func (s *StateStore) loadQueue(ctx context.Context, scope mqtt.NamespaceScope, id string, epoch uint64) (*sessionCheckpoint, error) {
	raw, err := loadSession.Run(ctx, s.db, []string{s.key(scope)}, "s"+id, fmt.Sprintf("%020d", epoch), "load").StringSlice()
	if err != nil || len(raw) == 0 {
		return nil, err
	}
	if len(raw)%2 != 0 {
		return nil, ErrMalformedFrame
	}
	var cp sessionCheckpoint
	if err := json.Unmarshal([]byte(raw[0]), &cp); err != nil {
		return nil, err
	}
	if cp.Owner.Epoch != epoch || cp.State.Client.ID != id || (len(raw) > 2 && len(cp.State.Inflight) > 0) {
		return nil, ErrMalformedFrame
	}
	if len(raw) > 2 {
		cp.State.Inflight = make([]storage.Message, 0, len(raw)/2-1)
	}
	for i := 2; i < len(raw); i += 2 {
		var m storage.Message
		if err := json.Unmarshal([]byte(raw[i+1]), &m); err != nil {
			return nil, err
		}
		if strconv.Itoa(int(m.PacketID)) != raw[i] {
			return nil, ErrMalformedFrame
		}
		cp.State.Inflight = append(cp.State.Inflight, m)
	}
	var size int64
	seen := make(map[uint16]bool, len(cp.State.Inflight))
	for i := range cp.State.Inflight {
		m := &cp.State.Inflight[i]
		if m.PacketID == 0 || seen[m.PacketID] || m.Client != id {
			return nil, ErrMalformedFrame
		}
		seen[m.PacketID] = true
		size += queuedBytes(m)
	}
	if strconv.FormatInt(size, 10) != raw[1] {
		return nil, errors.New("inconsistent queue storage charge")
	}
	return &cp, nil
}
