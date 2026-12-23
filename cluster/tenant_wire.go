// SPDX-License-Identifier: MIT

package cluster

import (
	"encoding/binary"
	"net"

	mqtt "github.com/upperz-llc/mqtt/v3"
)

const (
	tenantProtocol   byte = 1
	frameTenantHello byte = 0x30 + iota
	frameTenant
	frameProbe
	frameSync
	frameOffline
	frameLifecycle
	frameBarrier
	frameFresh
)

// The high nibble separates a namespace encoding from all legacy Raft
// command tags. The low nibble is the schema version.
const scopeEncoding byte = 0xa0 | tenantProtocol

func appendScope(b []byte, s mqtt.NamespaceScope) []byte {
	b = appendString(append(b, scopeEncoding), s.ID)
	return binary.AppendUvarint(b, s.Generation)
}

func readScope(b []byte) (mqtt.NamespaceScope, []byte, error) {
	var s mqtt.NamespaceScope
	if len(b) == 0 || b[0] != scopeEncoding {
		return s, nil, ErrMalformedFrame
	}
	id, b, err := readString(b[1:])
	if err != nil {
		return s, nil, err
	}
	gen, n := binary.Uvarint(b)
	s = mqtt.NamespaceScope{ID: id, Generation: gen}
	if n <= 0 || !s.Valid() {
		return s, nil, ErrMalformedFrame
	}
	return s, b[n:], nil
}

func (c *Cluster) protocol() uint8 {
	if c.tenants != nil {
		return tenantProtocol
	}
	return 0
}

func (c *Cluster) compatibleMeta(b []byte) (meta, bool) {
	m, ok := decodeMeta(b)
	return m, ok && m.Protocol == c.protocol()
}

func (c *Cluster) hello() []byte {
	if c.tenants != nil {
		return encodeFrame(frameTenantHello, append([]byte{tenantProtocol}, c.opts.NodeName...))
	}
	return encodeFrame(frameHello, []byte(c.opts.NodeName))
}

func (c *Cluster) wrapFrame(frame []byte) []byte {
	if c.namespace == nil {
		return frame
	}
	b := appendScope(make([]byte, frameHeaderSize, len(frame)+len(c.scope.ID)+24), c.scope)
	b = append(b, frame[0])
	b = append(b, frame[frameHeaderSize:]...)
	b[0] = frameTenant
	binary.BigEndian.PutUint32(b[1:], uint32(len(b)-frameHeaderSize))
	return b
}

// selectFrame rejects mixed-mode traffic before interpreting any operation.
// Unknown or retired scopes are discarded independently of other tenants on
// the same ordered peer link.
func (c *Cluster) selectFrame(t byte, b []byte) (*Cluster, byte, []byte, error) {
	if c.tenants == nil {
		if t == frameTenant || t == frameTenantHello || t == frameProbe || t == frameLifecycle || t == frameOffline {
			return nil, 0, nil, ErrMalformedFrame
		}
		return c, t, b, nil
	}
	if t != frameTenant {
		return nil, 0, nil, ErrMalformedFrame
	}
	s, b, err := readScope(b)
	if err != nil || len(b) == 0 {
		return nil, 0, nil, ErrMalformedFrame
	}
	v := c.partition(s)
	if v == nil {
		return nil, 0, nil, ErrNamespaceUnavailable
	}
	return v, b[0], b[1:], nil
}

func (c *Cluster) incomingRequest(conn net.Conn, t byte, body []byte) {
	if t == frameFresh || c.tenants != nil && t == frameBarrier {
		c.serveRequest(conn, t, body)
		return
	}
	if c.tenants != nil && t == frameProbe && len(body) == 1 && body[0] == tenantProtocol {
		b := appendString(nil, "")
		b = appendString(b, c.opts.NodeName)
		c.serveRequest(conn, frameConfirmRequest, append(b, 0))
		return
	}
	v, op, b, err := c.selectFrame(t, body)
	if err != nil {
		return
	}
	if v.namespace != nil && op != frameLifecycle && op != frameConfirmRequest && op != frameReleaseRequest && op != frameOffline && !v.scopeAllowed() {
		return
	}
	v.serveRequest(conn, op, b)
}

func (c *Cluster) receivePeer(node string, gen uint64, t byte, body []byte) error {
	v, op, b, err := c.selectFrame(t, body)
	if err == ErrNamespaceUnavailable {
		return nil
	}
	if err != nil {
		return err
	}
	if c.tenants != nil {
		if !v.scopeAllowed() {
			return nil
		}
		if !v.remote.isCurrent(node, gen) {
			return nil
		}
	}
	switch op {
	case frameSync:
		if v.namespace == nil || len(b) != 0 {
			return ErrMalformedFrame
		}
		v.syncPeer(node)
	case frameRoutes:
		filters, rest, err := readStrings(b)
		if err != nil || len(rest) > 0 {
			return ErrMalformedFrame
		}
		v.remote.set(node, gen, filters)
	case frameRouteAdd:
		v.remote.add(node, gen, string(b))
	case frameRouteDelete:
		v.remote.delete(node, gen, string(b))
	case framePublish:
		pk, shared, err := decodePublish(b)
		if err != nil {
			return err
		}
		v.deliver(pk, shared)
	case frameRetained:
		version, deleted, pk, err := decodeRetained(b)
		if err != nil {
			return err
		}
		v.applyRetained(version, deleted, pk)
	default:
		return ErrMalformedFrame
	}
	return nil
}

func (r *remoteRoutes) isCurrent(node string, gen uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.current(node, gen)
}

func (r *remoteRoutes) setGeneration(node string, gen uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gen[node] = gen
}

func (c *Cluster) attachRoutes(node string, gen uint64) {
	if c.tenants != nil {
		for _, v := range c.partitions() {
			v.remote.setGeneration(node, gen)
		}
	}
}

func (c *Cluster) writeRPC(conn net.Conn, t byte, body []byte) error {
	b := encodeFrame(t, body)
	if c.tenants != nil && c.namespace == nil && t != frameBarrier && t != frameFresh {
		if t != frameConfirmRequest {
			return ErrMalformedFrame
		}
		b = encodeFrame(frameProbe, []byte{tenantProtocol})
	}
	_, err := conn.Write(c.wrapFrame(b))
	return err
}

func (c *Cluster) readResponse(t byte, b []byte) (byte, []byte, error) {
	if c.namespace == nil {
		return t, b, nil
	}
	v, op, payload, err := c.selectFrame(t, b)
	if err != nil || v != c {
		return 0, nil, ErrMalformedFrame
	}
	return op, payload, nil
}

func (c *Cluster) checkNamespaces() error {
	if c.tenants == nil {
		return nil
	}
	// A voter missing an active tenant would reject valid connections after
	// load balancing, even though its other local registrations are ready.
	c.tenants.mu.RLock()
	for _, t := range c.tenants.state {
		if !t.Deleted && !t.Suspended && c.partition(t.Scope) == nil {
			c.tenants.mu.RUnlock()
			return ErrNamespaceUnavailable
		}
	}
	c.tenants.mu.RUnlock()
	for _, v := range c.partitions() {
		status, ok := c.tenants.status(v.scope)
		if v.storeFailed.Load() || !ok || status.Limits != v.namespace.Limits() || status.Deleted || !status.Suspended && !v.ready.Load() {
			return ErrNamespaceUnavailable
		}
	}
	return nil
}
