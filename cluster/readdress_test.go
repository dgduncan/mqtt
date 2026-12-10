// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2026 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
)

// reclaimOptions are test options with a short dead-node reclaim time, so a replaced node
// can rejoin gossip at a new address soon after its predecessor is declared dead.
func reclaimOptions(name string, seeds ...string) Options {
	o := testOptions(name, seeds...)
	o.Memberlist.DeadNodeReclaimTime = 100 * time.Millisecond
	return o
}

// raftAddrs returns the addresses in a node's raft configuration, by server ID.
func raftAddrs(n *node) map[string]string {
	f := n.cluster.raft.GetConfiguration()
	if f.Error() != nil {
		return nil
	}
	out := map[string]string{}
	for _, s := range f.Configuration().Servers {
		out[string(s.ID)] = string(s.Address)
	}
	return out
}

// Two voters are replaced at once, as in a disrupted rolling update: they come back under
// the same names at new addresses with empty raft stores, while the surviving voter has
// lost its leader. The survivor must find them at their new addresses through gossip and
// win an election with their votes. Before, it kept calling elections at their old
// addresses, and the registry stayed without a leader until an operator intervened.
func TestRaftRecoversWhenVotersReturnAtNewAddresses(t *testing.T) {
	first := newNodeWithOptions(t, reclaimOptions("r1"))
	nodes := []*node{
		first,
		newNodeWithOptions(t, reclaimOptions("r2", first.cluster.Addr())),
		newNodeWithOptions(t, reclaimOptions("r3", first.cluster.Addr())),
	}
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if len(n.cluster.Members()) != 3 || !n.cluster.inContact() || raftVoters(n) != 3 {
				return false
			}
		}
		return true
	}, waitFor*4, tick)

	survivor, replaced := nodesByRole(t, nodes)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, err := survivor.cluster.claim(ctx, "kept")
	cancel()
	require.NoError(t, err)

	oldAddrs := raftAddrs(survivor)
	for _, n := range replaced {
		isolate(t, n)
		n.close()
	}
	require.Eventually(t, func() bool { return survivor.cluster.raft.State() != raft.Leader }, waitFor, tick,
		"the survivor must lose leadership without a quorum")

	var fresh []*node
	for _, n := range replaced {
		fresh = append(fresh, newNodeWithOptions(t, reclaimOptions(n.cluster.Name(), survivor.cluster.Addr())))
	}
	all := append([]*node{survivor}, fresh...)

	require.Eventually(t, func() bool {
		addrs := raftAddrs(survivor)
		for _, n := range fresh {
			name := n.cluster.Name()
			if addrs[name] != n.cluster.stream.Addr().String() || addrs[name] == oldAddrs[name] {
				return false
			}
		}
		for _, n := range all {
			if !n.cluster.inContact() {
				return false
			}
		}
		return true
	}, waitFor*6, tick, "the registry must elect a leader and record the new addresses")

	for _, n := range fresh {
		require.Eventually(t, func() bool {
			o, ok := n.cluster.registry.owner("kept")
			return ok && o.Node == survivor.cluster.Name()
		}, waitFor, tick, "the replacement must receive the surviving registry")
		require.Eventually(t, func() bool { return n.cluster.CheckReady(context.Background()) == nil }, waitFor, tick)
	}
}

// The replacements start before the survivor has declared their predecessors dead, so it
// refuses their new addresses when they join. Gossip state is otherwise pulled only every
// 60 seconds here, so the survivor would only accept them that late: they must join again
// while out of contact with the registry.
func TestReplacementsRejoinAfterEarlyConflict(t *testing.T) {
	slow := func(name string, seeds ...string) Options {
		o := reclaimOptions(name, seeds...)
		o.Memberlist.PushPullInterval = time.Minute
		return o
	}
	first := newNodeWithOptions(t, slow("e1"))
	second := newNodeWithOptions(t, slow("e2", first.cluster.Addr()))
	nodes := []*node{first, second, newNodeWithOptions(t, slow("e3", first.cluster.Addr(), second.cluster.Addr()))}
	require.Eventually(t, func() bool {
		for _, n := range nodes {
			if len(n.cluster.Members()) != 3 || !n.cluster.inContact() || raftVoters(n) != 3 {
				return false
			}
		}
		return true
	}, waitFor*4, tick)

	survivor, replaced := nodesByRole(t, nodes)
	var fresh []*node
	for _, n := range replaced {
		isolate(t, n)
		n.close()
	}
	for _, n := range replaced {
		fresh = append(fresh, newNodeWithOptions(t, slow(n.cluster.Name(), survivor.cluster.Addr())))
	}
	all := append([]*node{survivor}, fresh...)

	require.Eventually(t, func() bool {
		for _, n := range all {
			if !n.cluster.inContact() || raftVoters(n) != 3 {
				return false
			}
		}
		return true
	}, waitFor*4, tick, "the replacements must be accepted well before the next push/pull")
}

func TestRaftAddressesFollowGossip(t *testing.T) {
	nodes := newCluster(t, "a1", "a2")
	a := raftAddresses{c: nodes[0].cluster}

	self, err := a.ServerAddr("a1")
	require.NoError(t, err)
	require.Equal(t, nodes[0].cluster.stream.Addr().String(), string(self))

	peer, err := a.ServerAddr("a2")
	require.NoError(t, err)
	require.Equal(t, nodes[1].cluster.stream.Addr().String(), string(peer))

	_, err = a.ServerAddr("unknown")
	require.ErrorIs(t, err, errAddressUnknown, "unknown IDs fall back to the configured address")
}

func TestDeadNodeReclaimTimeDefault(t *testing.T) {
	o := testOptions("d1")
	o.Memberlist.DeadNodeReclaimTime = 0
	n := newNodeWithOptions(t, o)
	require.Equal(t, deadNodeReclaimTime, o.Memberlist.DeadNodeReclaimTime)
	require.NotNil(t, n.cluster.ml)

	keep := testOptions("d2")
	keep.Memberlist.DeadNodeReclaimTime = -1
	newNodeWithOptions(t, keep)
	require.Equal(t, time.Duration(-1), keep.Memberlist.DeadNodeReclaimTime)
}
