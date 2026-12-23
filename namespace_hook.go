// SPDX-License-Identifier: MIT

package mqtt

import (
	"time"

	"github.com/upperz-llc/mqtt/v3/packets"
)

// Admission is an optional namespace policy decision. Reason and RetryAfter
// are host diagnostics. The broker only sends standard MQTT reason codes.
type Admission struct {
	Action     AdmissionAction
	Reason     string
	RetryAfter time.Duration
}

type AdmissionAction uint8

const (
	Allow AdmissionAction = iota
	Reject
	Disconnect
)

// NamespacePacketGuard runs after reading a complete fixed header, before
// allocating a body. It must not block. Only PUBLISH supports soft rejection.
// SUBSCRIBE and UNSUBSCRIBE limits must request Disconnect to stop churn.
type NamespacePacketGuard interface {
	AdmitPacket(principal, clientID string, packetType byte, wireBytes int) Admission
}

// NamespaceConnectionGuard runs outside broker locks. AdmitConnect follows
// authentication, before session claim. OnGuardDisconnect runs once on a
// forced packet guard disconnect, before closing the connection. These
// lifecycle callbacks may perform bounded shared-store operations.
type NamespaceConnectionGuard interface {
	AdmitConnect(principal, clientID string) Admission
	OnGuardDisconnect(principal, clientID string, decision Admission)
}

// NamespaceTransportGuard can pace final PUBLISH writes and inspect live
// connection activity on the broker's maintenance tick. An allowed delivery
// with a delay reserves its bytes now and waits only on the subscriber.
type NamespaceTransportGuard interface {
	WatchConnections() bool
	CheckConnection(principal, clientID string, idle, stalled time.Duration) Admission
	AdmitDelivery(principal, clientID string, wireBytes int) Admission
}

// NamespaceAuthEvent contains no credentials or unverified tenant identifiers.
type NamespaceAuthEvent struct {
	Remote        string
	Scope         NamespaceScope // populated only on success
	Authenticated bool
}

type guardDisconnect struct{ decision Admission }

func (*guardDisconnect) Error() string { return "namespace guard disconnected client" }
func (*guardDisconnect) Unwrap() error { return packets.ErrQuotaExceeded }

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
