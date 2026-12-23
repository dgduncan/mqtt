// SPDX-License-Identifier: MIT

package cluster

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"unicode/utf8"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/hashicorp/raft"
)

const (
	cmdOpen byte = 0x40 + iota
	cmdSuspend
	cmdResume
	cmdRetire
	cmdOffline
	cmdRecover
)

type tenantStatus struct {
	Scope     mqtt.NamespaceScope  `json:"scope"`
	Limits    mqtt.NamespaceLimits `json:"limits"`
	Suspended bool                 `json:"suspended,omitempty"`
	Deleted   bool                 `json:"deleted,omitempty"`
}
type tenantRecord struct {
	tenantStatus
	registry *registry
	online   map[string]bool
}

// tenantFSM multiplexes one replicated log over independently scoped
// registries. The state transition depends solely on the log entry, never on
// local credential configuration, gossip membership or a local wall clock.
type tenantFSM struct {
	mu    sync.RWMutex
	root  *Cluster
	state map[string]*tenantRecord
}

func newTenantFSM(c *Cluster) *tenantFSM {
	return &tenantFSM{root: c, state: make(map[string]*tenantRecord)}
}

func (f *tenantFSM) record(status tenantStatus) *tenantRecord {
	t := &tenantRecord{tenantStatus: status, registry: newRegistry(), online: make(map[string]bool)}
	if f.root != nil {
		t.registry.onClaim = func(id string, o, prev owner) {
			if v := f.root.partition(status.Scope); v != nil {
				v.onClaim(id, o, prev)
			}
		}
	}
	return t
}

func (f *tenantFSM) status(scope mqtt.NamespaceScope) (tenantStatus, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if t := f.state[scope.ID]; t != nil {
		if t.Scope == scope {
			return t.tenantStatus, true
		}
		if t.Scope.Generation > scope.Generation {
			return tenantStatus{Scope: scope, Deleted: true}, true
		}
	}
	return tenantStatus{}, false
}

func (f *tenantFSM) active(scope mqtt.NamespaceScope, limits mqtt.NamespaceLimits) bool {
	s, ok := f.status(scope)
	return ok && !s.Deleted && !s.Suspended && s.Limits == limits
}

func encodeNamespaceOpen(l mqtt.NamespaceLimits) []byte {
	cmd := binary.AppendUvarint([]byte{cmdOpen}, l.MaxClients)
	cmd = binary.AppendUvarint(cmd, l.MaxSessions)
	if l.Storage != (mqtt.StorageLimits{}) {
		cmd = binary.AppendUvarint(cmd, l.Storage.MaxRetainedMessages)
		cmd = binary.AppendUvarint(cmd, l.Storage.MaxRetainedBytes)
		cmd = binary.AppendUvarint(cmd, l.Storage.MaxQueuedBytes)
	}
	return cmd
}

func (f *tenantFSM) Apply(l *raft.Log) any {
	scope, cmd, err := readScope(l.Data)
	if err != nil || len(cmd) == 0 {
		return ErrMalformedFrame
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	t := f.state[scope.ID]
	op, b := cmd[0], cmd[1:]
	if op == cmdOpen {
		clients, n := binary.Uvarint(b)
		if n <= 0 {
			return ErrMalformedFrame
		}
		sessions, k := binary.Uvarint(b[n:])
		if k <= 0 {
			return ErrMalformedFrame
		}
		limits := mqtt.NamespaceLimits{MaxClients: clients, MaxSessions: sessions}
		// Original registrations ended after the two session limits.
		if b = b[k+n:]; len(b) > 0 {
			s := &limits.Storage
			for _, dst := range []*uint64{&s.MaxRetainedMessages, &s.MaxRetainedBytes, &s.MaxQueuedBytes} {
				v, n := binary.Uvarint(b)
				if n <= 0 {
					return ErrMalformedFrame
				}
				*dst = v
				b = b[n:]
			}
			if len(b) != 0 || !s.Valid() {
				return ErrMalformedFrame
			}
		}
		if t != nil {
			if t.Scope == scope && !t.Deleted && t.Limits == limits {
				return true
			}
			if !t.Deleted || t.Scope.Generation >= scope.Generation {
				return ErrNamespaceConflict
			}
		}
		f.state[scope.ID] = f.record(tenantStatus{Scope: scope, Limits: limits})
		return true
	}
	if t == nil || t.Scope != scope {
		return ErrNamespaceUnavailable
	}
	if op == cmdRetire && len(b) == 0 {
		f.state[scope.ID] = f.record(tenantStatus{Scope: scope, Deleted: true})
		return true
	}
	if t.Deleted {
		return ErrNamespaceUnavailable
	}
	if (op == cmdSuspend || op == cmdResume) && len(b) == 0 {
		t.Suspended = op == cmdSuspend
		return true
	}
	id, b, err := readString(b)
	if err != nil || id == "" || !utf8.ValidString(id) {
		return ErrMalformedFrame
	}
	node, b, err := readString(b)
	if err != nil || node == "" || !utf8.ValidString(node) {
		return ErrMalformedFrame
	}
	// A vanished member can come back with the same name. Compare the
	// exact previous epoch in the FSM before installing its saved state.
	if op == cmdRecover {
		prev, rest, err := readOwner(b)
		if err != nil || len(rest) > 0 || prev.Node == "" || prev.Epoch == 0 {
			return ErrMalformedFrame
		}
		if existing, ok := t.registry.owner(id); !ok || existing != prev {
			return claimResult{}
		}
		op = cmdClaimIf
		b = appendString(nil, prev.Node)
		cmd = encodeClaimIf(id, node, prev.Node)
	}
	switch op {
	case cmdClaim, cmdClaimIf:
		if t.Suspended {
			return ErrNamespaceUnavailable
		}
		if op == cmdClaimIf {
			expected, rest, e := readString(b)
			if e != nil || expected == "" || len(rest) != 0 {
				return ErrMalformedFrame
			}
		} else if len(b) != 0 {
			return ErrMalformedFrame
		}
		if _, exists := t.registry.owner(id); !exists && t.Limits.MaxSessions > 0 && uint64(len(t.registry.owners)) >= t.Limits.MaxSessions {
			return ErrNamespaceQuota
		}
		if op == cmdClaim && !t.online[id] && t.Limits.MaxClients > 0 && uint64(len(t.online)) >= t.Limits.MaxClients {
			return ErrNamespaceQuota
		}
	case cmdConfirm, cmdRelease, cmdOffline:
		epoch, n := binary.Uvarint(b)
		if n <= 0 || n != len(b) || epoch == 0 {
			return ErrMalformedFrame
		}
		if op == cmdOffline {
			if o, ok := t.registry.owner(id); ok && o.Node == node && o.Epoch == epoch {
				delete(t.online, id)
				return true
			}
			return false
		}
	default:
		return ErrMalformedFrame
	}
	res := t.registry.Apply(&raft.Log{Index: l.Index, Data: cmd})
	if claim, ok := res.(claimResult); ok && claim.Epoch != 0 {
		if op == cmdClaim {
			t.online[id] = true
		} else {
			delete(t.online, id)
		}
	}
	if op == cmdRelease && res == true {
		delete(t.online, id)
	}
	return res
}

type tenantSnapshotEntry struct {
	tenantStatus
	Sessions registryState   `json:"sessions"`
	Online   map[string]bool `json:"online,omitempty"`
}
type tenantSnapshot struct {
	Version int                   `json:"namespace_version"`
	Tenants []tenantSnapshotEntry `json:"tenants"`
}

func (f *tenantFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	s := &tenantSnapshot{Version: 1, Tenants: make([]tenantSnapshotEntry, 0, len(f.state))}
	for _, t := range f.state {
		rs, err := t.registry.Snapshot()
		if err != nil {
			return nil, err
		}
		e := tenantSnapshotEntry{tenantStatus: t.tenantStatus, Sessions: rs.(*registrySnapshot).state, Online: map[string]bool{}}
		for id := range t.online {
			e.Online[id] = true
		}
		s.Tenants = append(s.Tenants, e)
	}
	return s, nil
}

func (s *tenantSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}
func (*tenantSnapshot) Release() {}

func (f *tenantFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var s tenantSnapshot
	d := json.NewDecoder(rc)
	d.DisallowUnknownFields()
	if err := d.Decode(&s); err != nil {
		return err
	}
	if s.Version != 1 || s.Tenants == nil || d.Decode(new(any)) != io.EOF {
		return errors.New("invalid namespace registry snapshot")
	}
	state := make(map[string]*tenantRecord, len(s.Tenants))
	for _, e := range s.Tenants {
		if !e.Scope.Valid() || !e.Limits.Storage.Valid() || state[e.Scope.ID] != nil || e.Sessions.Owners == nil || e.Deleted && (e.Suspended || len(e.Sessions.Owners) > 0) {
			return ErrMalformedFrame
		}
		t := f.record(e.tenantStatus)
		for id, o := range e.Sessions.Owners {
			if id == "" || o.Node == "" || o.Epoch == 0 {
				return ErrMalformedFrame
			}
			t.registry.owners[id] = o
		}
		for id, h := range e.Sessions.History {
			cur, ok := t.registry.owners[id]
			if !ok || len(h) > historyLength {
				return ErrMalformedFrame
			}
			for _, old := range h {
				if old.Node == "" || old.Epoch == 0 || old.Epoch >= cur.Epoch {
					return ErrMalformedFrame
				}
				cur = old
			}
			t.registry.history[id] = h
		}
		for id, online := range e.Online {
			if _, ok := t.registry.owners[id]; !ok || !online {
				return ErrMalformedFrame
			}
			t.online[id] = true
		}
		if t.Limits.MaxClients > 0 && uint64(len(t.online)) > t.Limits.MaxClients || t.Limits.MaxSessions > 0 && uint64(len(t.registry.owners)) > t.Limits.MaxSessions {
			return ErrMalformedFrame
		}
		state[e.Scope.ID] = t
	}
	f.mu.Lock()
	f.state = state
	f.mu.Unlock()
	if f.root != nil {
		for _, v := range f.root.partitions() {
			v.sweepSuperseded()
		}
	}
	return nil
}
