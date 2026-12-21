// SPDX-License-Identifier: MIT

package mqtt

import "github.com/dgduncan/mqtt/v3/packets"

// NamespaceHook can veto authorized operations and observe customer traffic.
// Calls are concurrent and synchronous. Implementations should use local
// state only. The hook receives no mutable MQTT packets, credentials, server
// handles or access to other namespaces.
type NamespaceHook interface {
	Scope() NamespaceScope
	AllowPublish(clientID string) bool
	AllowSubscription(held int) bool
	OnQuotaExceeded()
	OnConnection(connected bool)
	OnIngress(wireBytes int64)
	OnDelivery(wireBytes int64)
	OnDrop()
}

func (n *Namespace) allowSubscription(cl *Client, filter string) bool {
	// The client's read loop applies each successful filter immediately.
	// Replacements, including repeats in one SUBSCRIBE, use the same slot.
	if _, exists := cl.State.Subscriptions.Get(filter); exists {
		return true
	}
	return n.hook.AllowSubscription(cl.State.Subscriptions.Len())
}

// Only this adapter is installed on the private broker view. It cannot
// override authentication, transform packets or participate in storage.
type namespaceEvents struct {
	HookBase
	events NamespaceHook
}

func (*namespaceEvents) ID() string { return "namespace-events" }
func (*namespaceEvents) Provides(event byte) bool {
	return event == OnPublished || event == OnPacketSent || event == OnPublishDropped
}

func publishWireBytes(pk packets.Packet) int64 {
	// The buffer passed to OnPacketSent may have already been drained.
	// Remaining is set by the decoder or final subscriber-specific encoder.
	n := pk.FixedHeader.Remaining
	size := int64(n) + 2
	for n >= 128 {
		n >>= 7
		size++
	}
	return size
}

func (h *namespaceEvents) OnPublished(cl *Client, pk packets.Packet) {
	if !cl.Net.Inline && !pk.Ignore {
		h.events.OnIngress(publishWireBytes(pk))
	}
}
func (h *namespaceEvents) OnPacketSent(cl *Client, pk packets.Packet, _ []byte) {
	if !cl.Net.Inline && pk.FixedHeader.Type == packets.Publish {
		h.events.OnDelivery(publishWireBytes(pk))
	}
}
func (h *namespaceEvents) OnPublishDropped(cl *Client, _ packets.Packet) {
	if !cl.Net.Inline {
		h.events.OnDrop()
	}
}
