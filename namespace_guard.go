// SPDX-License-Identifier: MIT

package mqtt

import (
	"sync/atomic"
	"time"

	"github.com/upperz-llc/mqtt/v3/packets"
)

// Guard setup and connection callbacks run outside the registry and session
// locks. No claim, takeover or will dispatch can precede this check.
func (s *Server) admitNamespaceClient(cl *Client) error {
	connections, _ := s.namespace.hook.(NamespaceConnectionGuard)
	cl.transport, _ = s.namespace.hook.(NamespaceTransportGuard)
	if cl.transport != nil && cl.transport.WatchConnections() {
		cl.activity = new(connectionActivity)
		cl.activity.last.Store(time.Now().UnixNano())
	}
	if connections != nil && connections.AdmitConnect(cl.identity.Principal, cl.ID).Action != Allow {
		reason := packets.ErrConnectionRateExceeded
		if cl.Properties.ProtocolVersion < 5 {
			reason = packets.ErrServerUnavailable
		}
		if err := s.SendConnack(cl, reason, false, nil); err != nil {
			return err
		}
		return reason
	}
	return nil
}

func (s *Server) readClient(cl *Client) error {
	var guard NamespacePacketGuard
	if s.namespace != nil {
		guard, _ = s.namespace.hook.(NamespacePacketGuard)
	}
	err := cl.read(s.receiveAdmittedPacket, guard)
	if denied, ok := err.(*guardDisconnect); ok {
		if handler, ok := s.namespace.hook.(NamespaceConnectionGuard); ok {
			handler.OnGuardDisconnect(cl.identity.Principal, cl.ID, denied.decision)
		}
		if cl.Properties.ProtocolVersion == 5 {
			_ = cl.Net.Conn.SetWriteDeadline(time.Now().Add(stopFlushTimeout))
			_ = s.DisconnectClient(cl, packets.ErrQuotaExceeded)
		}
	}
	return err
}

type connectionActivity struct {
	last    atomic.Int64
	writing atomic.Int64
}

func (cl *Client) checkActivity(now time.Time) {
	a := cl.activity
	if a == nil || cl.Closed() {
		return
	}
	var stalled time.Duration
	if since := a.writing.Load(); since != 0 {
		stalled = now.Sub(time.Unix(0, since))
	}
	idle := now.Sub(time.Unix(0, a.last.Load()))
	if cl.transport.CheckConnection(cl.identity.Principal, cl.ID, idle, stalled).Action == Disconnect {
		// Never wait for a blocked writer or send another frame from the
		// shared maintenance loop. Closing also unblocks the session reader.
		_ = cl.Net.Conn.Close()
	}
}

func (cl *Client) reserveDelivery(size int) error {
	decision := cl.transport.AdmitDelivery(cl.identity.Principal, cl.ID, size)
	if decision.Action != Allow {
		// Keep unacknowledged QoS state for session replay. Dropping a
		// single write could also invalidate the next topic alias.
		cl.Stop(packets.ErrQuotaExceeded)
		return packets.ErrQuotaExceeded
	}
	if decision.RetryAfter > 0 {
		timer := time.NewTimer(decision.RetryAfter)
		select {
		case <-timer.C:
		case <-cl.State.open.Done():
			timer.Stop()
			return ErrConnectionClosed
		}
	}
	return nil
}
