// SPDX-License-Identifier: MIT

package main

import (
	"encoding/base64"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/stretchr/testify/require"
)

func TestTenantConfig(t *testing.T) {
	env := map[string]string{"MQTT_NODE_NAME": "test-0", "MQTT_NAMESPACE_FILE": "tenants.json"}
	_, err := parseConfig(nil, envOf(env))
	require.Error(t, err)
	env["MQTT_GOSSIP_KEY"] = base64.StdEncoding.EncodeToString(make([]byte, 32))
	env["MQTT_PEER_TLS_DIR"] = "certs"
	_, err = parseConfig(nil, envOf(env))
	require.NoError(t, err)
	for _, k := range []string{"MQTT_ALLOW_ALL", "MQTT_AUTH_FILE", "MQTT_VALKEY_URL"} {
		env[k] = "true"
		_, err = parseConfig(nil, envOf(env))
		require.Error(t, err)
		delete(env, k)
	}
	env["MQTT_VALKEY_URL"] = "redis://example.invalid:6379"
	env["MQTT_DATA_DIR"] = "dir"
	env["MQTT_STATE_PREFIX"] = "test"
	_, err = parseConfig(nil, envOf(env))
	require.NoError(t, err)
}

func TestTenantCredentials(t *testing.T) {
	file := filepath.Join(t.TempDir(), "tenants.json")
	load := func(doc string) (*mqtt.Server, error) {
		require.NoError(t, os.WriteFile(file, []byte(doc), 0600))
		return configuredServer(&config{NamespaceFile: file}, slog.Default(), nil)
	}
	for _, doc := range []string{
		`{}`, `{"tenants":[]}`, `{"tenants":[{"id":"a","users":[{"username":"u","password":"p"}]}]}`,
		`{"tenants":[{"id":"a","generation":1,"users":[{"username":"u","password":"p","read":["a/#/b"]}]}]}`,
		`{"tenants":[{"id":"a","generation":1,"users":[{"username":"u","password":"p","typo":true}]}]}`,
		`{"tenants":[{"id":"a","generation":1,"users":[{"username":"u","password":"p"}]},{"id":"b","generation":1,"users":[{"username":"u","password":"q"}]}]}`,
	} {
		_, err := load(doc)
		require.Error(t, err, doc)
	}
	s, err := load(`{"tenants":[{"id":"team","generation":7,"max_clients":1,"users":[{"username":"u","password":"p","client_id":"unit"}]}]}`)
	require.NoError(t, err)
	defer s.Close()
	cl := &mqtt.Client{ID: "unit"}
	pk := packets.Packet{Connect: packets.ConnectParams{Username: []byte("u"), Password: []byte("p")}}
	identity, err := s.Options.AuthenticateNamespace(cl, pk)
	require.NoError(t, err)
	require.Equal(t, mqtt.NamespaceScope{ID: "team", Generation: 7}, identity.Namespace.Scope())
	require.Equal(t, uint64(1), identity.Namespace.Limits().MaxClients)
	cl.ID = "other"
	_, err = s.Options.AuthenticateNamespace(cl, pk)
	require.Error(t, err)
	cl.ID = "unit"
	pk.Connect.Password = []byte("wrong")
	_, err = s.Options.AuthenticateNamespace(cl, pk)
	require.Error(t, err)
	users := tenantCredentials{"u": {ns: identity.Namespace, ClientID: "unit", Read: []string{"events/+/ok", "user/#"}, Write: []string{"updates/me"}}}
	for _, f := range []string{"events/a/ok", "events/+/ok", "$share/work/events/+/ok", "user", "user/#", "user/+"} {
		require.True(t, users.authorize(identity, "unit", f, false), f)
	}
	for _, f := range []string{"#", "events/#", "events/+/+", "$share/work/#", "$SYS/broker/clients", "updates/me"} {
		require.False(t, users.authorize(identity, "unit", f, false), f)
	}
	require.True(t, users.authorize(identity, "unit", "updates/me", true))
	require.False(t, users.authorize(identity, "unit", "user/1", true))
	require.False(t, permits("#", "$SYS/x"))
	require.False(t, permits("+/a", "$SYS/a"))
	require.True(t, permits("$SYS/#", "$SYS/x"))
}
