// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package cluster

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/hashicorp/raft"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/hooks/storage"
	"github.com/upperz-llc/mqtt/v3/packets"
)

// Request frames. A request is sent on its own connection to a node's forward listener,
// in place of a hello, and is answered with a single frameResponse.
const (
	frameClaimRequest    byte = iota + 0x10 // body: client id, node
	frameReleaseRequest                     // body: client id, node, epoch
	frameTakeoverRequest                    // body: client id, epoch, clean
	frameResponse                           // body: status, then a payload or error message
	frameAdoptRequest                       // body: client id, draining node
	frameConfirmRequest                     // body: client id, node, epoch
)

// Response statuses.
const (
	statusOK byte = iota
	statusError
	statusStaleClaim
	statusNotLeader
	statusNotHeld
	statusQuota
	statusUnavailable
)

var (
	ErrNoQuorum       = errors.New("cluster session registry unavailable")
	errStaleClaim     = errors.New("session has a newer claim")
	errNotLeader      = errors.New("node is not the registry leader")
	errNotHeld        = errors.New("node does not hold the session")
	errPeerUnknown    = errors.New("peer is not a cluster member")
	errRemoteResponse = errors.New("cluster request failed")
	errLeaderUnknown  = errors.New("registry leader is unknown")
)

// RegistryRPCError identifies a failed remote registry request. Unwrap preserves
// transport errors, context cancellation, and registry response errors for callers.
type RegistryRPCError struct {
	Operation string
	Peer      string
	Phase     string
	Elapsed   time.Duration
	Err       error
}

func (e *RegistryRPCError) Error() string {
	return fmt.Sprintf("registry %s peer=%s phase=%s elapsed=%s: %v", e.Operation, e.Peer, e.Phase, e.Elapsed, e.Err)
}

func (e *RegistryRPCError) Unwrap() error { return e.Err }

func registryRequestName(t byte) string {
	switch t {
	case frameClaimRequest:
		return "claim"
	case frameReleaseRequest:
		return "release"
	case frameTakeoverRequest:
		return "takeover"
	case frameAdoptRequest:
		return "adopt"
	case frameConfirmRequest:
		return "confirm"
	case frameOffline:
		return "offline"
	case frameLifecycle:
		return "namespace lifecycle"
	case frameBarrier:
		return "namespace barrier"
	case frameFresh:
		return "bootstrap probe"
	default:
		return fmt.Sprintf("frame-%02x", t)
	}
}

// sessionState is a session moved between nodes.
type sessionState struct {
	DelayedWill   *packets.Packet        `json:"delayed_will,omitempty"`
	Scope         *mqtt.NamespaceScope   `json:"scope,omitempty"`
	Client        storage.Client         `json:"client"`
	Subscriptions []storage.Subscription `json:"subscriptions,omitempty"`
	Inflight      []storage.Message      `json:"inflight,omitempty"`
}

// call sends a request to a node and returns the response payload. Connecting is bounded by
// the claim timeout, so an unreachable node is detected quickly, but the response may take
// as long as ctx allows.
func (c *Cluster) call(ctx context.Context, addr string, t byte, body []byte) (payload []byte, err error) {
	started := time.Now()
	phase := "connect"
	c.metrics.registryRPCCalls.Add(1)
	defer func() {
		if err == nil {
			return
		}
		if ctx.Err() != nil {
			err = errors.Join(err, ctx.Err())
		}
		c.metrics.registryRPCFailures.Add(1)
		var netErr net.Error
		if errors.Is(err, context.DeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout() {
			c.metrics.registryRPCTimeouts.Add(1)
		}
		rpcErr := &RegistryRPCError{Operation: registryRequestName(t), Peer: addr, Phase: phase, Elapsed: time.Since(started), Err: err}
		c.log.Debug("registry request failed", "operation", rpcErr.Operation, "peer", addr,
			"phase", phase, "elapsed", rpcErr.Elapsed, "error", err)
		err = rpcErr
	}()

	conn, err := dialPeer(ctx, addr, c.opts.ClaimTimeout, c.opts.PeerTLS)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	phase = "deadline"
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
	}

	phase = "write"
	if err := c.writeRPC(conn, t, body); err != nil {
		return nil, err
	}

	phase = "read"
	rt, resp, err := readFrame(bufio.NewReader(conn))
	if err != nil {
		return nil, err
	}

	phase = "response"
	rt, resp, err = c.readResponse(rt, resp)
	if err != nil {
		return nil, err
	}
	if rt != frameResponse || len(resp) == 0 {
		return nil, ErrMalformedFrame
	}

	switch resp[0] {
	case statusOK:
		return resp[1:], nil
	case statusStaleClaim:
		return nil, errStaleClaim
	case statusNotLeader:
		return nil, errNotLeader
	case statusQuota:
		return nil, ErrNamespaceQuota
	case statusUnavailable:
		return nil, ErrNamespaceUnavailable
	case statusNotHeld:
		return nil, errNotHeld
	default:
		return nil, errors.Join(errRemoteResponse, errors.New(string(resp[1:])))
	}
}

// serveRequest answers a single request frame.
func (c *Cluster) serveRequest(conn net.Conn, t byte, body []byte) {
	payload, err := c.handleRequest(t, body)

	resp := []byte{statusOK}
	switch {
	case errors.Is(err, errStaleClaim):
		resp = []byte{statusStaleClaim}
	case errors.Is(err, errNotLeader):
		resp = []byte{statusNotLeader}
	case errors.Is(err, ErrNamespaceQuota):
		resp = []byte{statusQuota}
	case errors.Is(err, ErrNamespaceUnavailable):
		resp = []byte{statusUnavailable}
	case errors.Is(err, errNotHeld):
		resp = []byte{statusNotHeld}
	case err != nil:
		resp = append([]byte{statusError}, err.Error()...)
	default:
		resp = append(resp, payload...)
	}

	_ = conn.SetWriteDeadline(time.Now().Add(c.opts.WriteTimeout))
	if _, err := conn.Write(c.wrapFrame(encodeFrame(frameResponse, resp))); err != nil {
		c.log.Debug("registry response failed", "operation", registryRequestName(t),
			"peer", conn.RemoteAddr().String(), "phase", "write_response", "error", err)
	}
}

func (c *Cluster) handleRequest(t byte, body []byte) ([]byte, error) {
	if t == frameFresh {
		if c.namespace != nil || c.raft == nil || len(body) != 1 || body[0] != c.protocol() {
			return nil, ErrMalformedFrame
		}
		if _, leader := c.raft.LeaderWithID(); c.raft.LastIndex() == 0 && leader == "" {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	}
	if t == frameBarrier {
		scope, rest, err := readScope(body)
		if err != nil || c.tenants == nil || c.namespace != nil || len(rest) != 1 {
			return nil, ErrMalformedFrame
		}
		if !c.observed(scope, rest[0]) {
			return nil, ErrNamespaceUnavailable
		}
		return body, nil
	}
	if t == frameLifecycle {
		if c.namespace == nil || len(body) != 1 || (body[0] != cmdRetire && body[0] != cmdSuspend && body[0] != cmdResume) {
			return nil, ErrMalformedFrame
		}
		ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
		defer cancel()
		_, err := c.applyLocal(ctx, body)
		return nil, err
	}
	id, b, err := readString(body)
	if err != nil {
		return nil, err
	}

	switch t {
	case frameClaimRequest, frameReleaseRequest, frameOffline:
		node, b, err := readString(b)
		if err != nil {
			return nil, err
		}

		ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
		defer cancel()

		if t == frameClaimRequest {
			cmd := encodeClaim(id, node)
			if len(b) > 0 { // a conditional claim
				expected, rest, err := readString(b)
				if err != nil || len(rest) > 0 || expected == "" {
					return nil, ErrMalformedFrame
				}
				cmd = encodeClaimIf(id, node, expected)
			}

			res, err := c.applyLocal(ctx, cmd)
			if err != nil {
				return nil, err
			}
			return encodeClaimResult(res.(claimResult)), nil
		}

		epoch, n := binary.Uvarint(b)
		if n <= 0 || n != len(b) {
			return nil, ErrMalformedFrame
		}
		cmd := encodeRelease(id, node, epoch)
		if t == frameOffline {
			if c.namespace == nil {
				return nil, ErrMalformedFrame
			}
			cmd[0] = cmdOffline
		}
		_, err = c.applyLocal(ctx, cmd)
		return nil, err

	case frameConfirmRequest:
		node, b, err := readString(b)
		if err != nil {
			return nil, err
		}
		epoch, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, ErrMalformedFrame
		}
		// Epoch zero cannot own a session. Reserve an empty-ID, zero-epoch
		// confirmation for a read-only readiness check. Older peers already
		// accept this request and confirm it through Raft, returning false;
		// that lets a new node become ready during a rolling upgrade.
		if c.namespace == nil && id == "" && epoch == 0 {
			ctx, cancel := context.WithTimeout(context.Background(), readinessTimeout)
			defer cancel()
			if err := c.verifyRegistry(ctx); err != nil {
				return nil, err
			}
			return []byte{0}, nil
		}

		ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
		defer cancel()
		res, err := c.applyLocal(ctx, encodeConfirm(id, node, epoch))
		if err != nil {
			return nil, err
		}
		if ok, _ := res.(bool); ok {
			return []byte{1}, nil
		}
		return []byte{0}, nil

	case frameAdoptRequest:
		from, b, err := readString(b)
		if err != nil || len(b) > 0 {
			return nil, ErrMalformedFrame
		}
		return nil, c.handleAdopt(id, from)

	case frameTakeoverRequest:
		epoch, n := binary.Uvarint(b)
		if n <= 0 || len(b) != n+1 || b[n] > 1 {
			return nil, ErrMalformedFrame
		}

		state, err := c.handleTakeover(id, epoch, b[n] == 1)
		if err != nil || state == nil {
			return nil, err
		}
		return json.Marshal(state)
	}

	return nil, ErrMalformedFrame
}

func appendOwner(b []byte, o owner) []byte {
	b = appendString(b, o.Node)
	return binary.AppendUvarint(b, o.Epoch)
}

func readOwner(b []byte) (o owner, rest []byte, err error) {
	o.Node, b, err = readString(b)
	if err != nil {
		return o, nil, err
	}

	epoch, n := binary.Uvarint(b)
	if n <= 0 {
		return o, nil, ErrMalformedFrame
	}
	o.Epoch = epoch
	return o, b[n:], nil
}

func encodeClaimResult(res claimResult) []byte {
	b := binary.AppendUvarint(nil, res.Epoch)
	b = appendOwner(b, res.Prev)
	b = binary.AppendUvarint(b, uint64(len(res.Older)))
	for _, o := range res.Older {
		b = appendOwner(b, o)
	}
	return b
}

func decodeClaimResult(b []byte) (res claimResult, err error) {
	epoch, n := binary.Uvarint(b)
	if n <= 0 {
		return res, ErrMalformedFrame
	}
	res.Epoch = epoch

	res.Prev, b, err = readOwner(b[n:])
	if err != nil {
		return res, err
	}

	count, n := binary.Uvarint(b)
	if n <= 0 || count > historyLength {
		return res, ErrMalformedFrame
	}
	b = b[n:]

	for i := uint64(0); i < count; i++ {
		var o owner
		if o, b, err = readOwner(b); err != nil {
			return res, err
		}
		res.Older = append(res.Older, o)
	}

	return res, nil
}

// applyLocal applies a registry command, if this node is the raft leader.
func (c *Cluster) applyLocal(ctx context.Context, cmd []byte) (any, error) {
	if c.raft == nil || c.raft.State() != raft.Leader {
		return nil, errNotLeader
	}

	timeout := c.opts.ClaimTimeout
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}

	if c.tenants != nil {
		if c.namespace == nil {
			return nil, ErrNamespaceUnavailable
		}
		cmd = append(appendScope(nil, c.scope), cmd...)
	}
	f := c.raft.Apply(cmd, timeout)
	if err := f.Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return nil, errNotLeader
		}
		return nil, err
	}

	if err, ok := f.Response().(error); ok {
		return nil, err
	}
	return f.Response(), nil
}

// claimRecoveryWait is how long a node whose claim failed after it was sent waits for the
// claim to appear in its own copy of the registry, in case it committed but the reply was
// lost. A committed entry reaches followers with the leader's next heartbeat.
const claimRecoveryWait = time.Millisecond * 500

// claimReplyWait is how long a claim waits for the leader's reply before it also watches
// this node's copy of the registry for the claim: a tenth of ClaimTimeout. The previous
// holder of a session drops it ClaimTimeout after it sees the claim, so a claim whose reply
// is lost must be taken up well within ClaimTimeout, not when the request times out.
func (c *Cluster) claimReplyWait() time.Duration {
	return c.opts.ClaimTimeout / 10
}

// propose applies a registry command through the leader, retrying through leader
// elections until ctx is done.
func (c *Cluster) propose(ctx context.Context, t byte, cmd, body []byte) (any, []byte, error) {
	return c.proposeOnce(ctx, t, cmd, body, nil)
}

// proposeOnce is propose for a command which mustn't be applied twice. An attempt can fail
// after the command was committed: the leader's reply may be lost, or its leadership lost
// once the entry was appended. So after a failed attempt, committed is asked whether this
// node's copy of the registry shows that the command took effect, and its result is used
// instead of proposing the command again. A request to the leader which has no reply
// within claimReplyWait is also abandoned as soon as committed reports the command. If
// every attempt fails, committed is asked again for up to claimRecoveryWait before giving
// up.
func (c *Cluster) proposeOnce(ctx context.Context, t byte, cmd, body []byte, committed func() (any, bool)) (any, []byte, error) {
	started := time.Now()
	var lastErr error
	attempted := false
	unavailable := func(cause error) (any, []byte, error) {
		if committed != nil && attempted {
			if res, ok := c.awaitCommitted(committed); ok {
				c.log.Info("registry request succeeded although its reply was lost",
					"request", registryRequestName(t), "elapsed", time.Since(started), "error", lastErr)
				return res, nil, nil
			}
		}
		return nil, nil, fmt.Errorf("registry %s failed after %s: %w", registryRequestName(t), time.Since(started),
			errors.Join(ErrNoQuorum, cause, lastErr))
	}
	recovered := func() (any, bool) {
		if committed == nil || !attempted {
			return nil, false
		}
		return committed()
	}
	for {
		if err := ctx.Err(); err != nil {
			return unavailable(err)
		}
		if c.raft.State() == raft.Leader {
			attempted = true
			res, err := c.applyLocal(ctx, cmd)
			if !errors.Is(err, errNotLeader) {
				return res, nil, err
			}
			if lastErr == nil {
				if errors.Is(err, ErrNamespaceQuota) || errors.Is(err, ErrNamespaceUnavailable) {
					return nil, nil, err
				}
				lastErr = err
			}
		} else if _, leader := c.raft.LeaderWithID(); leader != "" {
			if addr := c.peerAddr(string(leader)); addr != "" {
				attempted = true
				resp, res, ok, err := c.callWatching(ctx, addr, t, body, committed)
				if ok {
					c.log.Info("registry request succeeded although its reply was lost",
						"request", registryRequestName(t), "elapsed", time.Since(started))
					return res, nil, nil
				}
				if err == nil {
					return nil, resp, nil
				}
				if errors.Is(err, ErrNamespaceQuota) || errors.Is(err, ErrNamespaceUnavailable) {
					return nil, nil, err
				}
				lastErr = err
			} else if lastErr == nil {
				lastErr = fmt.Errorf("registry leader %s: %w", leader, errPeerUnknown)
			}
		} else if lastErr == nil {
			lastErr = errLeaderUnknown
		}

		if res, ok := recovered(); ok {
			c.log.Info("registry request succeeded although its reply was lost",
				"request", registryRequestName(t), "elapsed", time.Since(started), "error", lastErr)
			return res, nil, nil
		}

		select {
		case <-ctx.Done():
			return unavailable(ctx.Err())
		case <-c.done:
			return nil, nil, fmt.Errorf("registry %s failed after %s: %w", registryRequestName(t), time.Since(started),
				errors.Join(ErrNoQuorum, net.ErrClosed, lastErr))
		case <-time.After(time.Millisecond * 50):
		}
	}
}

// callWatching sends a request to the leader like call. If committed is set and there is
// no reply within claimReplyWait, it also polls committed, and returns its result (with
// ok) as soon as it reports the command, abandoning the request.
func (c *Cluster) callWatching(ctx context.Context, addr string, t byte, body []byte, committed func() (any, bool)) (resp []byte, res any, ok bool, err error) {
	if committed == nil {
		resp, err = c.call(ctx, addr, t, body)
		return resp, nil, false, err
	}

	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type reply struct {
		resp []byte
		err  error
	}
	replies := make(chan reply, 1)
	go func() {
		resp, err := c.call(callCtx, addr, t, body)
		replies <- reply{resp, err}
	}()

	wait := time.NewTimer(c.claimReplyWait())
	defer wait.Stop()
	var poll <-chan time.Time
	for {
		select {
		case r := <-replies:
			return r.resp, nil, false, r.err
		case <-wait.C:
			tick := time.NewTicker(time.Millisecond * 10)
			defer tick.Stop()
			poll = tick.C
		case <-poll:
			if res, ok := committed(); ok {
				return nil, res, true, nil
			}
		}
	}
}

// awaitCommitted polls committed for up to claimRecoveryWait.
func (c *Cluster) awaitCommitted(committed func() (any, bool)) (any, bool) {
	deadline := time.Now().Add(claimRecoveryWait)
	for {
		if res, ok := committed(); ok {
			return res, true
		}
		if time.Now().After(deadline) {
			return nil, false
		}
		select {
		case <-c.done:
			return nil, false
		case <-time.After(time.Millisecond * 10):
		}
	}
}

// claim records this node as the owner of a client's session.
func (c *Cluster) claim(ctx context.Context, id string) (claimResult, error) {
	body := appendString(nil, id)
	body = appendString(body, c.opts.NodeName)
	res, resp, err := c.proposeOnce(ctx, frameClaimRequest, encodeClaim(id, c.opts.NodeName), body, c.claimCommitted(id))
	if err != nil {
		return claimResult{}, err
	}

	if res != nil {
		return res.(claimResult), nil
	}
	return decodeClaimResult(resp)
}

// claimCommitted reports a claim on a client's session by this node which has committed
// since it was called, as seen in this node's copy of the registry. A claim whose reply is
// lost still takes effect: the node holding the session gives it up once it sees the claim.
// If the claimant then refused the client, nobody would take the session over and it would
// be dropped, so the claimant carries on with the committed claim instead.
func (c *Cluster) claimCommitted(id string) func() (any, bool) {
	before, _ := c.sessionRegistry().owner(id)
	return func() (any, bool) {
		res, ok := c.sessionRegistry().claimedSince(id, c.opts.NodeName, before.Epoch)
		return res, ok
	}
}

// claimIf records this node as the owner of a client's session, if it is unowned or owned
// by expected. A refused claim returns a zero epoch.
func (c *Cluster) claimIf(ctx context.Context, id, expected string) (claimResult, error) {
	body := appendString(nil, id)
	body = appendString(body, c.opts.NodeName)
	body = appendString(body, expected)
	res, resp, err := c.proposeOnce(ctx, frameClaimRequest, encodeClaimIf(id, c.opts.NodeName, expected), body, c.claimCommitted(id))
	if err != nil {
		return claimResult{}, err
	}

	if res != nil {
		return res.(claimResult), nil
	}
	return decodeClaimResult(resp)
}

// confirm checks with the registry leader that this node still owns a session at epoch.
func (c *Cluster) confirm(ctx context.Context, id string, epoch uint64) (bool, error) {
	body := appendString(nil, id)
	body = appendString(body, c.opts.NodeName)
	body = binary.AppendUvarint(body, epoch)
	res, resp, err := c.propose(ctx, frameConfirmRequest, encodeConfirm(id, c.opts.NodeName, epoch), body)
	if err != nil {
		return false, err
	}

	if res != nil {
		ok, _ := res.(bool)
		return ok, nil
	}
	return len(resp) == 1 && resp[0] == 1, nil
}

// release removes this node's claim on a client's session, if it hasn't been claimed since.
func (c *Cluster) release(id string, epoch uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), c.opts.ClaimTimeout)
	defer cancel()

	body := appendString(nil, id)
	body = appendString(body, c.opts.NodeName)
	body = binary.AppendUvarint(body, epoch)
	if _, _, err := c.propose(ctx, frameReleaseRequest, encodeRelease(id, c.opts.NodeName, epoch), body); err != nil {
		c.log.Debug("failed to release session claim", "client", id, "epoch", epoch, "error", err)
	}
}

// takeover asks a node to give up a client's session, returning its state unless clean is
// true. errStaleClaim means the node holds a newer claim than epoch, and errNotHeld that it
// doesn't have the session.
func (c *Cluster) takeover(node, id string, epoch uint64, clean bool) (*sessionState, error) {
	addr := c.peerAddr(node)
	if addr == "" {
		return nil, errPeerUnknown
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.takeoverTimeout())
	defer cancel()

	body := appendString(nil, id)
	body = binary.AppendUvarint(body, epoch)
	if clean {
		body = append(body, 1)
	} else {
		body = append(body, 0)
	}

	resp, err := c.call(ctx, addr, frameTakeoverRequest, body)
	if err != nil || len(resp) == 0 {
		return nil, err
	}

	state := new(sessionState)
	if err := json.Unmarshal(resp, state); err != nil {
		return nil, err
	}
	if !c.validSession(id, state) {
		return nil, ErrMalformedFrame
	}
	return state, nil
}

func (c *Cluster) validSession(id string, state *sessionState) bool {
	if w := state.DelayedWill; w != nil && (w.Origin != id || w.FixedHeader.Type != packets.Publish || w.Expiry <= 0 || !mqtt.IsValidFilter(w.TopicName, true)) {
		return false
	}
	if state.Client.ID != id {
		return false
	}
	if c.namespace != nil {
		if state.Scope == nil || *state.Scope != c.scope || state.Client.Principal == "" {
			return false
		}
	} else if state.Scope != nil {
		return false
	}
	for _, sub := range state.Subscriptions {
		if sub.Client != id || !mqtt.IsValidFilter(sub.Filter, false) {
			return false
		}
	}
	for _, msg := range state.Inflight {
		if msg.Client != id {
			return false
		}
	}
	return true
}

// peerAddr returns the forward address of a node, or "" if it isn't a known peer.
func (c *Cluster) peerAddr(node string) string {
	c.peersMu.RLock()
	defer c.peersMu.RUnlock()
	if p, ok := c.peers[node]; ok {
		return p.address()
	}
	return ""
}
