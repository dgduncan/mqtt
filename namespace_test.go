// SPDX-License-Identifier: MIT

package mqtt

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/upperz-llc/mqtt/v3/hooks/storage"
	"github.com/upperz-llc/mqtt/v3/listeners"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/stretchr/testify/require"
)

type namespaceFixture struct {
	server *Server
	wire   *Server
	addr   string
	a, b   *Namespace
}

func testNamespaceACL(id NamespaceIdentity, clientID, topic string, write bool) bool {
	return id.Principal == "user-"+id.Namespace.ID() && clientID != "" && topic != "forbidden"
}

func newNamespaceFixture(t *testing.T) *namespaceFixture {
	t.Helper()
	return newNamespaceFixtureWithObserver(t, nil)
}

func newNamespaceFixtureWithObserver(t *testing.T, observer func(NamespaceAuthEvent)) *namespaceFixture {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	f := &namespaceFixture{wire: New(&Options{Logger: logger})}
	f.server = New(&Options{
		Logger:          logger,
		InlineClient:    true,
		OnNamespaceAuth: observer,
		AuthenticateNamespace: func(cl *Client, pk packets.Packet) (NamespaceIdentity, error) {
			user := string(pk.Connect.Username)
			if string(pk.Connect.Password) != "password-"+user {
				return NamespaceIdentity{}, errors.New("invalid password")
			}
			switch user {
			case "a":
				return NamespaceIdentity{f.a, "user-a"}, nil
			case "b":
				return NamespaceIdentity{f.b, "user-b"}, nil
			default:
				return NamespaceIdentity{}, nil // even a nil error must fail closed
			}
		},
	})
	var err error
	f.a, err = f.server.RegisterNamespace("a", testNamespaceACL)
	require.NoError(t, err)
	f.b, err = f.server.RegisterNamespace("b", testNamespaceACL)
	require.NoError(t, err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f.addr = l.Addr().String()
	require.NoError(t, f.server.AddListener(listeners.NewNet("tcp", l)))
	require.NoError(t, f.server.Serve())
	t.Cleanup(func() {
		require.NoError(t, f.server.Close())
		require.NoError(t, f.wire.Close())
	})
	return f
}

func namespaceConnect(user, clientID string) packets.Packet {
	return packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Connect},
		ProtocolVersion: 5,
		Connect: packets.ConnectParams{
			ProtocolName: []byte("MQTT"), Keepalive: 60, ClientIdentifier: clientID,
			UsernameFlag: true, Username: []byte(user),
			PasswordFlag: true, Password: []byte("password-" + user),
		},
		Properties: packets.Properties{SessionExpiryIntervalFlag: true, SessionExpiryInterval: 120},
	}
}

// Exercise real TCP framing and the listener path. The separate wire client
// keeps test-side packet accounting out of the server under test.
func (f *namespaceFixture) dial(t *testing.T, pk packets.Packet, want packets.Code) (*Client, bool) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", f.addr, 2*time.Second)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	cl := f.wire.NewClient(conn, "test", pk.Connect.ClientIdentifier, false)
	cl.Properties.ProtocolVersion = pk.ProtocolVersion
	require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, cl.WritePacket(pk))
	ack := readNamespacePacket(t, cl, packets.Connack)
	require.Equal(t, want.Code, ack.ReasonCode)
	return cl, ack.SessionPresent
}

func (f *namespaceFixture) connect(t *testing.T, user, clientID string) *Client {
	t.Helper()
	cl, present := f.dial(t, namespaceConnect(user, clientID), packets.CodeSuccess)
	require.False(t, present)
	return cl
}

func readNamespacePacket(t *testing.T, cl *Client, typ byte) packets.Packet {
	t.Helper()
	var fh packets.FixedHeader
	require.NoError(t, cl.ReadFixedHeader(&fh))
	require.Equal(t, typ, fh.Type)
	pk, err := cl.ReadPacket(&fh)
	require.NoError(t, err)
	return pk
}

func namespaceSubscribe(t *testing.T, cl *Client, filter string, want byte) {
	t.Helper()
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: 1,
		Filters: packets.Subscriptions{{Filter: filter}},
	}))
	require.Equal(t, []byte{want}, readNamespacePacket(t, cl, packets.Suback).ReasonCodes)
}

func namespacePublish(t *testing.T, cl *Client, topic, value string, retain bool) {
	t.Helper()
	require.NoError(t, cl.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: retain},
		PacketID:    7, TopicName: topic, Payload: []byte(value),
	}))
	require.Zero(t, readNamespacePacket(t, cl, packets.Puback).ReasonCode)
}

func expectNamespaceMessage(t *testing.T, cl *Client, topic, value string, retained bool) {
	t.Helper()
	msg := readNamespacePacket(t, cl, packets.Publish)
	require.Equal(t, topic, msg.TopicName)
	require.Equal(t, value, string(msg.Payload))
	require.Equal(t, retained, msg.FixedHeader.Retain)
}

func TestNamespaceWireIsolation(t *testing.T) {
	for _, filter := range []string{"#", "orders/+", "$share/work/orders/+"} {
		t.Run(filter, func(t *testing.T) {
			f := newNamespaceFixture(t)
			a, b := f.connect(t, "a", "device"), f.connect(t, "b", "device")
			namespaceSubscribe(t, a, filter, 0)
			namespaceSubscribe(t, b, filter, 0)
			pubA, pubB := f.connect(t, "a", "pub"), f.connect(t, "b", "pub")
			// Alternating positive deliveries surface leaks in either direction
			// without relying on a sleep or an absence-of-data timeout.
			namespacePublish(t, pubA, "orders/1", "A", false)
			expectNamespaceMessage(t, a, "orders/1", "A", false)
			namespacePublish(t, pubB, "orders/1", "B", false)
			expectNamespaceMessage(t, b, "orders/1", "B", false)
			namespacePublish(t, pubA, "orders/1", "A2", false)
			expectNamespaceMessage(t, a, "orders/1", "A2", false)
			require.Zero(t, f.server.Clients.Len())
			for _, n := range []*Namespace{f.a, f.b} {
				stats, err := n.Stats()
				require.NoError(t, err)
				require.EqualValues(t, 2, stats.ClientsConnected)
				require.EqualValues(t, 1, stats.Subscriptions)
			}
		})
	}
}

func TestNamespaceSessionResume(t *testing.T) {
	f := newNamespaceFixture(t)
	a, b := f.connect(t, "a", "device"), f.connect(t, "b", "device")
	namespaceSubscribe(t, a, "orders/#", 0)
	namespaceSubscribe(t, b, "orders/#", 0)
	require.NoError(t, a.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}}))
	var fh packets.FixedHeader
	require.ErrorIs(t, a.ReadFixedHeader(&fh), io.EOF)
	a, present := f.dial(t, namespaceConnect("a", "device"), packets.CodeSuccess)
	require.True(t, present)
	require.NoError(t, f.a.Publish("orders/1", []byte("resumed"), false, 0))
	expectNamespaceMessage(t, a, "orders/1", "resumed", false)
	require.NoError(t, f.b.Publish("orders/1", []byte("still connected"), false, 0))
	expectNamespaceMessage(t, b, "orders/1", "still connected", false)
}

func TestNamespaceRetainedAndClose(t *testing.T) {
	f := newNamespaceFixture(t)
	pubA, pubB := f.connect(t, "a", "pub"), f.connect(t, "b", "pub")
	namespacePublish(t, pubA, "orders/1", "A", true)
	namespacePublish(t, pubB, "orders/1", "B", true)
	a, b := f.connect(t, "a", "device"), f.connect(t, "b", "device")
	namespaceSubscribe(t, a, "orders/#", 0)
	namespaceSubscribe(t, b, "orders/#", 0)
	expectNamespaceMessage(t, a, "orders/1", "A", true)
	expectNamespaceMessage(t, b, "orders/1", "B", true)
	namespacePublish(t, pubA, "orders/1", "", true)
	expectNamespaceMessage(t, a, "orders/1", "", false)

	require.NoError(t, f.a.Close())
	var fh packets.FixedHeader
	require.ErrorIs(t, a.ReadFixedHeader(&fh), io.EOF)
	replacement, err := f.server.RegisterNamespace("a", testNamespaceACL)
	require.NoError(t, err)
	require.ErrorIs(t, f.a.Publish("orders/1", nil, false, 0), ErrNamespaceClosed)
	f.dial(t, namespaceConnect("a", "device"), packets.ErrBadUsernameOrPassword)
	stats, err := replacement.Stats()
	require.NoError(t, err)
	require.Zero(t, stats.Retained)
	require.Zero(t, stats.ClientsTotal)
	b2 := f.connect(t, "b", "other")
	namespaceSubscribe(t, b2, "#", 0)
	expectNamespaceMessage(t, b2, "orders/1", "B", true)
	namespacePublish(t, pubB, "orders/1", "B2", false)
	expectNamespaceMessage(t, b, "orders/1", "B2", false)
}

func TestNamespaceAuthenticationEvents(t *testing.T) {
	events := make(chan NamespaceAuthEvent, 2)
	f := newNamespaceFixtureWithObserver(t, func(event NamespaceAuthEvent) { events <- event })
	f.connect(t, "a", "device")
	ok := <-events
	require.True(t, ok.Authenticated)
	require.Equal(t, f.a.Scope(), ok.Scope)
	require.NotEmpty(t, ok.Remote)
	wrong := namespaceConnect("a", "device")
	wrong.Connect.Password = []byte("bad")
	f.dial(t, wrong, packets.ErrBadUsernameOrPassword)
	bad := <-events
	require.False(t, bad.Authenticated)
	require.Zero(t, bad.Scope)
	require.NotEmpty(t, bad.Remote)
}

func TestNamespaceAuthenticationAndACL(t *testing.T) {
	f := newNamespaceFixture(t)
	a := f.connect(t, "a", "device")
	namespaceSubscribe(t, a, "forbidden", packets.ErrNotAuthorized.Code)
	namespaceSubscribe(t, a, "#", 0)
	enhanced := namespaceConnect("a", "device")
	enhanced.Properties.AuthenticationMethod = "unsupported"
	f.dial(t, enhanced, packets.ErrBadAuthenticationMethod)
	wrong := namespaceConnect("a", "device")
	wrong.Connect.Password = []byte("password-b")
	f.dial(t, wrong, packets.ErrBadUsernameOrPassword)
	f.dial(t, namespaceConnect("unknown", "device"), packets.ErrBadUsernameOrPassword)
	will := namespaceConnect("a", "device")
	will.Connect.WillFlag, will.Connect.WillTopic = true, "forbidden"
	will.Connect.WillPayload = []byte("denied")
	f.dial(t, will, packets.ErrNotAuthorized)
	// Rejected logins must leave the original session untouched.
	require.NoError(t, f.a.Publish("orders/1", []byte("ok"), false, 0))
	expectNamespaceMessage(t, a, "orders/1", "ok", false)
	for _, name := range []string{"forbidden", ""} {
		require.NoError(t, a.WritePacket(packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: 8,
			TopicName: name, Properties: packets.Properties{TopicAliasFlag: true, TopicAlias: 1},
		}))
		require.Equal(t, packets.ErrNotAuthorized.Code, readNamespacePacket(t, a, packets.Puback).ReasonCode)
	}
}

func TestNamespaceEmbeddedAPI(t *testing.T) {
	f := newNamespaceFixture(t)
	_, err := f.wire.RegisterNamespace("x", testNamespaceACL)
	require.ErrorIs(t, err, ErrNamespaceDisabled)
	_, err = f.server.RegisterNamespace("x", nil)
	require.ErrorIs(t, err, ErrNamespaceInvalid)
	_, err = f.server.RegisterNamespace("a", testNamespaceACL)
	require.ErrorIs(t, err, ErrNamespaceExists)
	require.ErrorIs(t, f.server.AddHook(new(HookBase), nil), ErrNamespaceHooks)
	require.ErrorIs(t, f.server.Publish("t", nil, false, 0), ErrNamespaceRequired)
	require.ErrorIs(t, f.server.Subscribe("#", 0, nil), ErrNamespaceRequired)
	require.ErrorIs(t, f.server.Unsubscribe("#", 0), ErrNamespaceRequired)
	require.ErrorIs(t, f.server.InjectPacket(nil, packets.Packet{}), ErrNamespaceRequired)
	_, err = f.server.RestoreSession(storage.Client{}, nil, nil)
	require.ErrorIs(t, err, ErrNamespaceRequired)

	var got []string
	handler := func(cl *Client, _ packets.Subscription, pk packets.Packet) {
		got = append(got, cl.Identity().Namespace.ID()+"/"+string(pk.Payload))
	}
	for _, n := range []*Namespace{f.a, f.b} {
		require.NoError(t, n.Subscribe("$SYS/relay/#", 1, handler))
	}
	require.NoError(t, f.a.Publish("$SYS/relay/allowance", []byte("A"), true, 0))
	require.NoError(t, f.a.Unsubscribe("$SYS/relay/#", 1))
	require.NoError(t, f.b.Publish("$SYS/relay/allowance", []byte("B"), true, 0))
	require.Equal(t, []string{"a/A", "b/B"}, got)
}

func TestNamespaceConcurrentClose(t *testing.T) {
	f := newNamespaceFixture(t)
	_ = f.connect(t, "a", "device")
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	require.NoError(t, f.a.Subscribe("hold", 1, func(_ *Client, _ packets.Subscription, _ packets.Packet) {
		close(started)
		<-release
	}))
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); _ = f.a.Publish("hold", nil, false, 0) }()
	<-started
	for range 2 {
		go func() { defer wg.Done(); _ = f.a.Close() }()
	}
	require.Eventually(t, func() bool {
		_, err := f.a.Stats()
		return errors.Is(err, ErrNamespaceClosed)
	}, time.Second, time.Millisecond)
	_, err := f.server.RegisterNamespace("a", testNamespaceACL)
	require.ErrorIs(t, err, ErrNamespaceExists)
	require.NoError(t, f.b.Publish("hold", nil, false, 0))
	unblock()
	wg.Wait()
	_, err = f.server.RegisterNamespace("a", testNamespaceACL)
	require.NoError(t, err)
}

func TestNamespaceDelayedWills(t *testing.T) {
	f := newNamespaceFixture(t)
	a, b := f.connect(t, "a", "watch"), f.connect(t, "b", "watch")
	namespaceSubscribe(t, a, "status", 0)
	namespaceSubscribe(t, b, "status", 0)
	for _, user := range []string{"a", "b"} {
		pk := namespaceConnect(user, "device")
		pk.Connect.WillFlag = true
		pk.Connect.WillTopic = "status"
		pk.Connect.WillPayload = []byte(user)
		pk.Connect.WillRetain = true
		pk.Connect.WillProperties.WillDelayInterval = 60
		cl, _ := f.dial(t, pk, packets.CodeSuccess)
		require.NoError(t, cl.Net.Conn.Close())
	}
	// Wait for both abrupt disconnects to queue their independent wills.
	require.Eventually(t, func() bool {
		for _, n := range []*Namespace{f.a, f.b} {
			info, err := n.Stats()
			if err != nil || info.ClientsConnected != 1 {
				return false
			}
		}
		return true
	}, time.Second, time.Millisecond)
	resumed, present := f.dial(t, namespaceConnect("a", "device"), packets.CodeSuccess)
	require.True(t, present)
	// CONNACK precedes cancellation. A round trip on the reconnected session
	// makes sure the cancellation has completed before advancing the clock.
	require.NoError(t, resumed.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}}))
	readNamespacePacket(t, resumed, packets.Pingresp)
	f.server.maintain(func(v *Server, now int64) {
		v.sendDelayedLWT(now + 61)
	})
	expectNamespaceMessage(t, b, "status", "b", false)
	require.NoError(t, f.a.Publish("status", []byte("online"), false, 0))
	expectNamespaceMessage(t, a, "status", "online", false)
	info, err := f.a.Stats()
	require.NoError(t, err)
	require.Zero(t, info.Retained)
	info, err = f.b.Stats()
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Retained)
}

func TestNamespaceClientLimitAndMQTT311(t *testing.T) {
	f := newNamespaceFixture(t)
	f.server.Options.Capabilities.MaximumClients = 2
	for _, user := range []string{"a", "b"} {
		pk := namespaceConnect(user, "device")
		pk.ProtocolVersion = 4
		cl, present := f.dial(t, pk, packets.CodeSuccess)
		require.False(t, present)
		namespaceSubscribe(t, cl, "orders/#", 0)
	}
	f.dial(t, namespaceConnect("a", "extra"), packets.ErrServerBusy)
	require.NoError(t, f.a.Close())
	f.connect(t, "b", "extra")
}

func TestNamespaceShutdownDuringConnect(t *testing.T) {
	s := New(&Options{AuthenticateNamespace: func(*Client, packets.Packet) (NamespaceIdentity, error) {
		return NamespaceIdentity{}, nil
	}})
	n, err := s.RegisterNamespace("a", testNamespaceACL)
	require.NoError(t, err)
	server, client := net.Pipe()
	defer client.Close()
	done := make(chan error, 1)
	go func() { done <- s.EstablishConnection("pipe", server) }()
	// Write only the first byte. Shutdown must interrupt the remaining read.
	require.NoError(t, client.SetDeadline(time.Now().Add(time.Second)))
	_, err = client.Write([]byte{0x10})
	require.NoError(t, err)
	require.NoError(t, s.Close())
	require.Error(t, <-done)
	require.ErrorIs(t, n.Publish("t", nil, false, 0), ErrNamespaceClosed)
	_, err = s.RegisterNamespace("b", testNamespaceACL)
	require.ErrorIs(t, err, ErrNamespaceClosed)
}

func TestNamespaceReplacedDuringAuthentication(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var original *Namespace
	s := New(&Options{AuthenticateNamespace: func(*Client, packets.Packet) (NamespaceIdentity, error) {
		identity := NamespaceIdentity{original, "user-a"}
		close(started)
		<-release
		return identity, nil
	}})
	defer s.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var err error
	original, err = s.RegisterNamespace("a", testNamespaceACL)
	require.NoError(t, err)
	server, client := net.Pipe()
	defer client.Close()
	done := make(chan error, 1)
	go func() { done <- s.EstablishConnection("pipe", server) }()
	require.NoError(t, client.SetDeadline(time.Now().Add(2*time.Second)))
	cl := s.NewClient(client, "test", "device", false)
	cl.Properties.ProtocolVersion = 5
	require.NoError(t, cl.WritePacket(namespaceConnect("a", "device")))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("authentication did not start")
	}
	require.NoError(t, original.Close())
	replacement, err := s.RegisterNamespace("a", testNamespaceACL)
	require.NoError(t, err)
	unblock()
	ack := readNamespacePacket(t, cl, packets.Connack)
	require.Equal(t, packets.ErrBadUsernameOrPassword.Code, ack.ReasonCode)
	require.ErrorIs(t, <-done, packets.ErrBadUsernameOrPassword)
	info, err := replacement.Stats()
	require.NoError(t, err)
	require.Zero(t, info.ClientsTotal)
}

func TestNamespaceCloseSuppressesWill(t *testing.T) {
	f := newNamespaceFixture(t)
	sent := make(chan struct{}, 1)
	require.NoError(t, f.a.Subscribe("status", 1, func(_ *Client, _ packets.Subscription, _ packets.Packet) {
		sent <- struct{}{}
	}))
	pk := namespaceConnect("a", "device")
	pk.Connect.WillFlag = true
	pk.Connect.WillTopic = "status"
	pk.Connect.WillPayload = []byte("offline")
	f.dial(t, pk, packets.CodeSuccess)
	require.NoError(t, f.a.Close())
	require.Empty(t, sent)
}

func TestNamespacePolicyReplacement(t *testing.T) {
	f := newNamespaceFixture(t)
	a := f.connect(t, "a", "device")
	b := f.connect(t, "b", "device")
	require.ErrorIs(t, f.a.SetACL(nil), ErrNamespaceInvalid)
	require.NoError(t, f.a.SetACL(func(NamespaceIdentity, string, string, bool) bool { return false }))
	for _, cl := range []*Client{a, b} {
		require.NoError(t, cl.WritePacket(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: 1, Filters: []packets.Subscription{{Filter: "events"}}}))
		ack := readNamespacePacket(t, cl, packets.Suback)
		if cl == a {
			require.Equal(t, []byte{packets.ErrNotAuthorized.Code}, ack.ReasonCodes)
		} else {
			require.Equal(t, []byte{0}, ack.ReasonCodes)
		}
	}
	pk := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish}, TopicName: "events", Payload: []byte("local")}
	require.NoError(t, f.b.DeliverLocal(pk, DeliverOptions{}))
	require.Equal(t, "local", string(readNamespacePacket(t, b, packets.Publish).Payload))
	require.NoError(t, f.b.InjectPacket(pk))
	require.Equal(t, "local", string(readNamespacePacket(t, b, packets.Publish).Payload))
	require.NoError(t, f.a.Close())
	require.ErrorIs(t, f.a.SetACL(testNamespaceACL), ErrNamespaceClosed)
	require.ErrorIs(t, f.a.InjectPacket(pk), ErrNamespaceClosed)
}
