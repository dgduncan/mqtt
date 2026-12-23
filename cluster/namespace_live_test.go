// SPDX-License-Identifier: MIT

package cluster

import (
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/upperz-llc/mqtt/v3/packets"
)

// TestNamespaceLive exercises three actual MQTT listeners. Use disposable
// test tenants named alpha and beta with read/write access to the test prefix.
func TestNamespaceLive(t *testing.T) {
	targets := os.Getenv("MQTT_TEST_NAMESPACE_ADDRS")
	if targets == "" {
		t.Skip("set MQTT_TEST_NAMESPACE_ADDRS for a live three-member test")
	}
	addrs := strings.Split(targets, ",")
	require.Len(t, addrs, 3)
	prefix := "tenant-test/" + strconv.FormatInt(time.Now().UnixNano(), 10)
	open := func(member int, user, id string, persist, clean bool) (*client, bool) {
		t.Helper()
		pass := os.Getenv("MQTT_TEST_" + strings.ToUpper(user) + "_PASSWORD")
		require.NotEmpty(t, pass)
		conn, err := net.DialTimeout("tcp", addrs[member], waitFor)
		require.NoError(t, err)
		opts := connectOptions{user: user, password: pass, persistent: !clean}
		if persist {
			opts.expiry = 120
		}
		cl, ack, err := connectWire(t, nil, conn, prefix+id, opts)
		require.NoError(t, err)
		require.Equal(t, packets.CodeSuccess.Code, ack.ReasonCode)
		return cl, ack.SessionPresent
	}
	a, _ := open(0, "alpha", "device", true, true)
	b, _ := open(0, "beta", "device", true, true)
	pa, _ := open(2, "alpha", "sender", false, true)
	pb, _ := open(2, "beta", "sender", false, true)
	for _, cl := range []*client{a, b} {
		cl.subscribe(prefix+"/events/#", 0)
		cl.subscribe("$share/work/"+prefix+"/jobs/+", 0)
	}
	// Probe eventual route convergence before asserting exact delivery order.
	for _, pair := range []struct {
		publisher, subscriber *client
		payload               string
	}{{pa, a, "alpha"}, {pb, b, "beta"}} {
		deadline := time.Now().Add(waitFor)
		for {
			pair.publisher.publish(prefix+"/events/ready", []byte(pair.payload), 1)
			pkt, ok := pair.subscriber.receive(200 * time.Millisecond)
			if !ok {
				require.True(t, time.Now().Before(deadline), "timed out waiting for %s routes", pair.payload)
				continue
			}
			require.Equal(t, pair.payload, string(pkt.Payload))
			break
		}
	}
	for _, suffix := range []string{"/jobs/1", "/events/1"} {
		pa.publish(prefix+suffix, []byte("A"), 1)
		expectTenant(t, a, "A")
		pb.publish(prefix+suffix, []byte("B"), 1)
		expectTenant(t, b, "B")
	}
	t.Log("wildcard and shared subscriptions delivered only within each tenant")
	pa.publishRetained(prefix+"/state", []byte("saved-A"))
	pb.publishRetained(prefix+"/state", []byte("saved-B"))
	// A live takeover of alpha must leave beta on the first member.
	kicked := make(chan byte, 1)
	go func() { code, _ := a.disconnected(waitFor); kicked <- code }()
	a2, present := open(1, "alpha", "device", true, false)
	require.True(t, present)
	require.Equal(t, packets.ErrSessionTakenOver.Code, <-kicked)
	pb.publish(prefix+"/events/2", []byte("beta still connected"), 1)
	expectTenant(t, b, "beta still connected")
	a2.subscribe(prefix+"/state", 0)
	expectTenant(t, a2, "saved-A")
	b.subscribe(prefix+"/state", 0)
	expectTenant(t, b, "saved-B")
	pa.publish(prefix+"/events/2", []byte("resumed alpha"), 1)
	expectTenant(t, a2, "resumed alpha")
	t.Log("live takeover moved the subscription, preserved beta and replayed independent retained values")
	pa.publishRetained(prefix+"/state", nil)
	pb.publishRetained(prefix+"/state", nil)
	for _, cl := range []*client{a2, b} {
		// DISCONNECT with session expiry zero removes the temporary session.
		cl.write([]byte{0xe0, 7, 0, 5, 0x11, 0, 0, 0, 0})
	}
}

// TestNamespaceLiveRecovery is split so an operator can drain, stop or replace
// the source member between the two invocations. Use a new token per run.
func TestNamespaceLiveRecovery(t *testing.T) {
	phase := os.Getenv("MQTT_TEST_RECOVERY_PHASE")
	if phase == "" {
		t.Skip("set MQTT_TEST_RECOVERY_PHASE to seed or resume")
	}
	addrs := strings.Split(os.Getenv("MQTT_TEST_NAMESPACE_ADDRS"), ",")
	require.Len(t, addrs, 3)
	token := os.Getenv("MQTT_TEST_RECOVERY_TOKEN")
	require.NotEmpty(t, token)
	require.Contains(t, []string{"seed", "resume"}, phase)
	topic := "tenant-test/" + token
	for _, user := range []string{"alpha", "beta"} {
		pass := os.Getenv("MQTT_TEST_" + strings.ToUpper(user) + "_PASSWORD")
		require.NotEmpty(t, pass)
		session := connectOptions{user: user, password: pass, persistent: true, expiry: 900}
		index := 0
		if phase == "resume" {
			index = 1
		}
		conn, err := net.DialTimeout("tcp", addrs[index], waitFor)
		require.NoError(t, err)
		cl, ack, err := connectWire(t, nil, conn, token, session)
		require.NoError(t, err)
		require.Equal(t, packets.CodeSuccess.Code, ack.ReasonCode)
		if phase == "resume" {
			require.True(t, ack.SessionPresent)
			expectTenant(t, cl, user+"-queued")
			cl.write([]byte{0xe0, 7, 0, 5, 0x11, 0, 0, 0, 0})
			t.Logf("%s recovered its own offline queue", user)
			continue
		}
		require.False(t, ack.SessionPresent)
		cl.subscribe(topic, 1)
		cl.write([]byte{0xe0, 0})
		_, ok := cl.read(waitFor)
		require.False(t, ok)
		pubConn, err := net.DialTimeout("tcp", addrs[0], waitFor)
		require.NoError(t, err)
		pub, ack, err := connectWire(t, nil, pubConn, token+"pub", connectOptions{user: user, password: pass})
		require.NoError(t, err)
		require.Zero(t, ack.ReasonCode)
		pub.publish(topic, []byte(user+"-queued"), 1)
		// A round trip after the PUBACK waits for the queued write and checkpoint.
		pub.write([]byte{0xc0, 0})
		pub.expect(packets.Pingresp)
		t.Logf("%s queued a QoS 1 message", user)
	}
}

// TestNamespaceLiveLimits requires an otherwise idle, disposable alpha tenant.
// Fill its client quota across all members, then try the same ID in beta.
func TestNamespaceLiveLimits(t *testing.T) {
	raw := os.Getenv("MQTT_TEST_ALPHA_CLIENT_LIMIT")
	if raw == "" {
		t.Skip("set MQTT_TEST_ALPHA_CLIENT_LIMIT for a disposable quota test")
	}
	limit, err := strconv.Atoi(raw)
	require.NoError(t, err)
	require.Positive(t, limit)
	addrs := strings.Split(os.Getenv("MQTT_TEST_NAMESPACE_ADDRS"), ",")
	require.Len(t, addrs, 3)
	prefix := "limit-" + strconv.FormatInt(time.Now().UnixNano(), 10) + "-"
	open := func(user string, index int, pass string) byte {
		t.Helper()
		require.NotEmpty(t, pass)
		conn, err := net.DialTimeout("tcp", addrs[index%len(addrs)], waitFor)
		require.NoError(t, err)
		_, ack, err := connectWire(t, nil, conn, prefix+strconv.Itoa(index), connectOptions{user: user, password: pass})
		require.NoError(t, err)
		return ack.ReasonCode
	}
	a, b := os.Getenv("MQTT_TEST_ALPHA_PASSWORD"), os.Getenv("MQTT_TEST_BETA_PASSWORD")
	require.Equal(t, packets.ErrBadUsernameOrPassword.Code, open("alpha", 0, b+"-wrong"))
	for i := 0; i < limit; i++ {
		require.Equal(t, packets.CodeSuccess.Code, open("alpha", i, a), "client %d", i)
	}
	require.Equal(t, packets.ErrQuotaExceeded.Code, open("alpha", limit, a))
	require.Equal(t, packets.CodeSuccess.Code, open("beta", 0, b))
	t.Logf("rejected wrong credentials and client %d over a shared limit of %d, admitted beta with the same client ID", limit+1, limit)
}
