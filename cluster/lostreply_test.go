// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package cluster

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

// lossyLeader returns the address of a registry endpoint which commits claims through the
// leader but never replies, as if every reply were lost, and a count of the claims it saw.
func lossyLeader(t *testing.T, leader *Cluster) (string, *atomic.Int64) {
	t.Helper()
	var claims atomic.Int64
	addr := rpcFixture(t, func(conn net.Conn, typ byte, body []byte) {
		if typ == frameClaimRequest {
			id, rest, err := readString(body)
			if err != nil {
				return
			}
			node, _, err := readString(rest)
			if err != nil {
				return
			}
			claims.Add(1)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = leader.applyLocal(ctx, encodeClaim(id, node))
			cancel()
		}
		var b [1]byte
		_, _ = conn.Read(b[:]) // hold the connection without replying
	})
	return addr, &claims
}

// nodesByRole returns the registry leader and the other nodes.
func nodesByRole(t *testing.T, nodes []*node) (*node, []*node) {
	t.Helper()
	var leader *node
	var followers []*node
	for _, n := range nodes {
		if n.cluster.raft.State() == raft.Leader {
			leader = n
		} else {
			followers = append(followers, n)
		}
	}
	require.NotNil(t, leader)
	return leader, followers
}

func TestClaimRecoversLostReply(t *testing.T) {
	nodes := newCluster(t, "n1", "n2", "n3")
	follower, leader := followerAndLeader(t, nodes)
	addr, claims := lossyLeader(t, leader)
	redirectRegistry(t, follower, leader.Name(), addr)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	res, err := follower.claim(ctx, "lost-reply")
	require.NoError(t, err, "a committed claim must be used even though its reply was lost")
	require.Positive(t, res.Epoch)
	require.Empty(t, res.Prev.Node)

	o, ok := leader.registry.owner("lost-reply")
	require.True(t, ok)
	require.Equal(t, follower.Name(), o.Node)
	require.Equal(t, o.Epoch, res.Epoch)
	require.EqualValues(t, 1, claims.Load(), "the claim must not be proposed again")
}

func TestClaimWithoutCommitStillFails(t *testing.T) {
	nodes := newCluster(t, "n1", "n2", "n3")
	follower, leader := followerAndLeader(t, nodes)
	addr := rpcFixture(t, func(conn net.Conn, _ byte, _ []byte) { var b [1]byte; _, _ = conn.Read(b[:]) })
	redirectRegistry(t, follower, leader.Name(), addr)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := follower.claim(ctx, "never-committed")
	require.ErrorIs(t, err, ErrNoQuorum)
	require.Less(t, time.Since(started), 100*time.Millisecond+claimRecoveryWait+time.Second)
	_, ok := leader.registry.owner("never-committed")
	require.False(t, ok)
}

// A client reconnecting through a node whose claim commits but whose reply is lost keeps
// its session: the node carries on with the claim and takes the session over, rather than
// refusing the client and leaving the previous owner to drop the session.
func TestSessionKeptWhenClaimReplyLost(t *testing.T) {
	nodes := newCluster(t, "n1", "n2", "n3")
	leader, followers := nodesByRole(t, nodes)
	claimant, holder := followers[0], followers[1]
	o := connectOptions{persistent: true, expiry: 60}

	c1, _ := connectWith(t, holder, "keeper", o)
	c1.subscribe("k/#", 1)
	waitOwner(t, nodes, "keeper", holder.cluster.Name())
	_ = c1.conn.Close()
	require.Eventually(t, func() bool { return !liveSession(holder, "keeper") }, waitFor, tick)

	pub := connect(t, holder, "pub", nil)
	pub.publish("k/x", []byte("queued"), 1)
	require.Eventually(t, func() bool {
		cl, ok := holder.server.Clients.Get("keeper")
		return ok && cl.State.Inflight.Len() == 1
	}, waitFor, tick)

	addr, claims := lossyLeader(t, leader.cluster)
	redirectRegistry(t, claimant.cluster, leader.cluster.Name(), addr)

	started := time.Now()
	c2, ack := connectWith(t, claimant, "keeper", o)
	require.True(t, ack.SessionPresent, "the session must be taken over, not lost")
	require.Less(t, time.Since(started), claimant.cluster.opts.ClaimTimeout/2,
		"the claim must be taken up well before the holder's grace period ends")
	pk, ok := c2.receive(waitFor)
	require.True(t, ok)
	require.Equal(t, []byte("queued"), pk.Payload)
	require.EqualValues(t, 1, claims.Load())
	waitOwner(t, nodes, "keeper", claimant.cluster.Name())

	_, held := holder.server.Clients.Get("keeper")
	require.False(t, held)
}
