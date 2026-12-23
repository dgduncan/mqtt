// SPDX-License-Identifier: MIT

package mqtt

import (
	"errors"

	"github.com/upperz-llc/mqtt/v3/packets"
)

var ErrNamespaceStorage = errors.New("namespace storage limits require a shared state store")

// StorageLimits bounds the logical records of one namespace generation.
// Zero disables an individual ceiling. Limits are part of the Raft registration.
type StorageLimits struct {
	MaxRetainedMessages uint64 `json:"max_retained_messages,omitempty"`
	MaxRetainedBytes    uint64 `json:"max_retained_bytes,omitempty"`
	MaxQueuedBytes      uint64 `json:"max_queued_bytes,omitempty"`
}

func (l StorageLimits) Valid() bool {
	// Integers used by the Valkey script must have exact representations.
	const maxExact = 1<<53 - 1
	return l.MaxRetainedMessages <= maxExact && l.MaxRetainedBytes <= maxExact && l.MaxQueuedBytes <= maxExact
}

func (l StorageLimits) RetainedLimited() bool {
	return l.MaxRetainedMessages != 0 || l.MaxRetainedBytes != 0
}

// NamespaceStorage belongs to the private coordinator view. A limited record
// must be committed before it becomes visible in the local indexes. A refused
// retained write can still be published live.
type NamespaceStorage interface {
	StoreRetained(pk packets.Packet) bool
	ExpireRetained(topic string, now int64)
	StoreInflight(cl *Client, pk packets.Packet, pending bool) (added, allowed bool)
}

func supportsStorage(c NamespaceCoordinator) bool {
	provider, ok := c.(interface{ HasStateStore() bool })
	return ok && provider.HasStateStore()
}

func (s *Server) bindCoordinator(c NamespaceCoordinator) error {
	h := c.BindNamespace(s.namespace, s)
	if s.namespace.limits.Storage != (StorageLimits{}) {
		store, ok := h.(NamespaceStorage)
		if !ok || !supportsStorage(c) {
			return ErrNamespaceStorage
		}
		s.storage = store
	}
	return s.AddHook(h, nil)
}

// Until the coordinator attaches, a capped registration cannot accept traffic.
func (n *Namespace) storageReady() bool {
	return n.limits.Storage == (StorageLimits{}) || n.view.storage != nil
}

// StorageRefused reports quota pressure without counting another ingress.
func (n *Namespace) StorageRefused() {
	if n.hook != nil {
		n.hook.OnQuotaExceeded()
	}
}

func (s *Server) queueLimited() bool {
	return s.storage != nil && s.namespace.limits.Storage.MaxQueuedBytes > 0
}

func (s *Server) storeInflight(cl *Client, pk packets.Packet, pending bool) (bool, bool) {
	if s.queueLimited() && !cl.Net.Inline {
		return s.storage.StoreInflight(cl, pk, pending)
	}
	if pending {
		return cl.State.Inflight.SetPending(pk), true
	}
	return cl.State.Inflight.Set(pk), true
}
