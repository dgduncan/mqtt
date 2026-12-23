// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/stretchr/testify/require"
)

func TestRunTenantGuardrails(t *testing.T) {
	ledger, store := workerLedger(t)
	dir := t.TempDir()
	cfg := singleNodeConfig(t)
	cfg.AllowAll = false
	cfg.GossipKey = make([]byte, 16)
	cfg.PeerTLSDir = dir
	cfg.NamespaceFile = filepath.Join(dir, "tenants.json")
	cfg.TenantPolicyFile = filepath.Join(dir, "policy.json")
	cfg.TenantMembers = 1
	cfg.TenantLedgerURL = "redis://" + store.Addr()
	cfg.StatePrefix = "worker-test"
	require.NoError(t, cfg.validate())
	cert := filepath.Join(dir, "tls.crt")
	writeCert(t, cert, filepath.Join(dir, "tls.key"), "mqtt-peer")
	ca, err := os.ReadFile(cert)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.crt"), ca, 0600))
	require.NoError(t, os.WriteFile(cfg.NamespaceFile, []byte(`{"tenants":[
		{"id":"first","generation":1,"users":[{"username":"a","password":"pass-a","write":["data"]}]},
		{"id":"second","generation":1,"users":[{"username":"b","password":"pass-b","write":["data"]}]}
	]}`), 0600))
	require.NoError(t, os.WriteFile(cfg.TenantPolicyFile, []byte(`{
		"limits":{"publishRatePerSecond":1},
		"guardrails":{"mode":"enforce","immediatePerSecond":3,"cooldowns":["30s"],"resetAfter":"1m"},
		"usage":{"syncInterval":"1h","maxSyncAge":"2h"}
	}`), 0600))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = run(ctx, cfg)
	}()
	stop := func() {
		cancel()
		select {
		case <-done:
			require.NoError(t, runErr)
		case <-time.After(15 * time.Second):
			t.Fatal("broker did not stop")
		}
	}
	t.Cleanup(stop)
	httpClient := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		resp, err := httpClient.Get("http://" + cfg.AdminAddr + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 15*time.Second, 100*time.Millisecond)

	wire := mqtt.New(&mqtt.Options{})
	defer wire.Close()
	expect := func(cl *mqtt.Client, typ byte, reason packets.Code) {
		t.Helper()
		var header packets.FixedHeader
		require.NoError(t, cl.ReadFixedHeader(&header))
		require.Equal(t, typ, header.Type)
		pk, err := cl.ReadPacket(&header)
		require.NoError(t, err)
		require.Equal(t, reason.Code, pk.ReasonCode)
	}
	connect := func(user, password string, want packets.Code) *mqtt.Client {
		t.Helper()
		conn, err := net.DialTimeout("tcp", cfg.MQTTAddr, time.Second)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
		cl := wire.NewClient(conn, "test", "device", false)
		cl.Properties.ProtocolVersion = 5
		authTestWrite(t, conn, packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect},
			Connect: packets.ConnectParams{
				ProtocolName: []byte("MQTT"), ClientIdentifier: "device", Clean: true, Keepalive: 30,
				UsernameFlag: true, Username: []byte(user), PasswordFlag: true, Password: []byte(password),
			}})
		expect(cl, packets.Connack, want)
		return cl
	}
	publish := func(cl *mqtt.Client, id uint16, want packets.Code) {
		t.Helper()
		authTestWrite(t, cl.Net.Conn, packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
			PacketID: id, TopicName: "data", Payload: []byte("probe")})
		expect(cl, packets.Puback, want)
	}

	connect("a", "wrong", packets.ErrBadUsernameOrPassword)
	first := connect("a", "pass-a", packets.CodeSuccess)
	publish(first, 1, packets.CodeSuccess)
	publish(first, 2, packets.ErrQuotaExceeded)
	// The third attempted publish triggers a disconnect at the fixed header.
	_, err = first.Net.Conn.Write([]byte{packets.Publish << 4, 12})
	require.NoError(t, err)
	expect(first, packets.Disconnect, packets.ErrQuotaExceeded)
	connect("a", "pass-a", packets.ErrConnectionRateExceeded)
	second := connect("b", "pass-b", packets.CodeSuccess)
	publish(second, 1, packets.CodeSuccess)

	// The periodic checkpoint is an hour away. Shutdown must flush both
	// namespaces, including the one with a client still connected.
	stop()
	for _, id := range []string{"first", "second"} {
		totals, err := ledger.Totals(t.Context(), mqtt.NamespaceScope{ID: id, Generation: 1}, time.Now())
		require.NoError(t, err)
		require.EqualValues(t, 1, totals.PublishIn, id)
	}
}
