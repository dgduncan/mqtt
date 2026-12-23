// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/cluster"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const brokerChart = "../../deploy/helm/mochi-cluster"

func renderTenantChart(t *testing.T, success bool, flags ...string) []byte {
	t.Helper()
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is required to render the chart")
	}
	args := []string{"template", "free", brokerChart, "--set", "cluster.gossipKey.existingSecret=broker-gossip"}
	out, err := exec.Command("helm", append(args, flags...)...).CombinedOutput()
	if success {
		require.NoError(t, err, "%s", out)
	} else {
		require.Error(t, err, "expected helm to reject %v", flags)
	}
	return out
}

// Feed the packaged example, the actual StatefulSet flags and the mounted
// ConfigMap to the binary. Substitute only the Kubernetes runtime values.
func TestHelmFreeTier(t *testing.T) {
	out := renderTenantChart(t, true, "-f", brokerChart+"/examples/free-tier.yaml")
	var args []string
	env := map[string]string{}
	var policyJSON, checksum string
	decoder := yaml.NewDecoder(bytes.NewReader(out))
	for {
		var doc struct {
			Kind string
			Data map[string]string
			Spec struct {
				Template struct {
					Metadata struct{ Annotations map[string]string }
					Spec     struct {
						Containers []struct {
							Args []string
							Env  []struct {
								Name, Value string
								ValueFrom   struct {
									SecretKeyRef struct{ Name, Key string } `yaml:"secretKeyRef"`
								} `yaml:"valueFrom"`
							}
						}
					}
				}
			}
		}
		err := decoder.Decode(&doc)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		switch doc.Kind {
		case "ConfigMap":
			policyJSON = doc.Data["policy.json"]
		case "StatefulSet":
			checksum = doc.Spec.Template.Metadata.Annotations["checksum/tenant-policy"]
			container := doc.Spec.Template.Spec.Containers[0]
			args = container.Args
			for _, e := range container.Env {
				env[e.Name] = e.Value
				if e.Name == "MQTT_VALKEY_URL" {
					require.Equal(t, "broker-valkey", e.ValueFrom.SecretKeyRef.Name)
					require.Equal(t, "url", e.ValueFrom.SecretKeyRef.Key)
				}
			}
		}
	}
	require.NotEmpty(t, policyJSON)
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte(policyJSON))), checksum)
	require.NotContains(t, env, "MQTT_ALLOW_ALL")
	require.Contains(t, env, "MQTT_VALKEY_URL")
	require.Contains(t, env, "MQTT_GOSSIP_KEY")
	require.Equal(t, "free-cell-us-1", env["MQTT_STATE_PREFIX"])
	env["MQTT_VALKEY_URL"] = "redis://" + miniredis.RunT(t).Addr()
	env["MQTT_GOSSIP_KEY"] = base64.StdEncoding.EncodeToString(make([]byte, 32))
	env["MQTT_NODE_NAME"] = "free-mochi-cluster-2"
	cfg, err := parseConfig(args, envOf(env))
	require.NoError(t, err)
	require.Equal(t, "/etc/mochi/policy/policy.json", cfg.TenantPolicyFile)
	require.Equal(t, 3, cfg.TenantMembers)
	cfg.DataDir = t.TempDir()
	cfg.TenantPolicyFile = filepath.Join(cfg.DataDir, "policy.json")
	cfg.NamespaceFile = filepath.Join(cfg.DataDir, "tenants.json")
	require.NoError(t, os.WriteFile(cfg.TenantPolicyFile, []byte(policyJSON), 0600))
	require.NoError(t, os.WriteFile(cfg.NamespaceFile, []byte(`{"tenants":[
		{"id":"a","generation":1,"max_clients":999,"max_sessions":150,"storage":{"max_queued_bytes":2048},"users":[{"username":"a","password":"a"}]},
		{"id":"b","generation":2,"users":[{"username":"b","password":"b"}]}
	]}`), 0600))

	logger := slog.New(slog.DiscardHandler)
	p, err := loadTenantPolicy(cfg, logger)
	require.NoError(t, err)
	opts := cluster.Options{NodeName: cfg.NodeName}
	closeStores, err := configureStorage(t.Context(), cfg, &opts, p)
	require.NoError(t, err)
	defer closeStores()
	require.NotNil(t, opts.StateStore)
	require.NotNil(t, p.opts.Ledger)
	now := time.Now()
	p.opts.Now = func() time.Time { return now }
	server, err := configuredServer(cfg, logger, p)
	require.NoError(t, err)
	defer server.Close()
	c := server.Options.Capabilities
	require.EqualValues(t, 256<<10, c.MaximumPacketSize)
	require.EqualValues(t, 20, c.ReceiveMaximum)
	require.EqualValues(t, 100, c.MaximumInflight)
	require.EqualValues(t, 3600, c.MaximumSessionExpiryInterval)
	require.Zero(t, c.TopicAliasMaximum)
	require.True(t, c.Compatibilities.NoInheritedPropertiesOnAck)
	require.Greater(t, c.MaximumClients, int64(100))
	limits := func(user string) mqtt.NamespaceLimits {
		id, err := server.Options.AuthenticateNamespace(&mqtt.Client{}, packets.Packet{
			Connect: packets.ConnectParams{Username: []byte(user), Password: []byte(user)},
		})
		require.NoError(t, err)
		return id.Namespace.Limits()
	}
	want := mqtt.NamespaceLimits{MaxClients: 100, MaxSessions: 200, Storage: mqtt.StorageLimits{
		MaxRetainedMessages: 1000, MaxRetainedBytes: 10 << 20, MaxQueuedBytes: 16 << 20,
	}}
	require.Equal(t, want, limits("b"))
	want.MaxSessions, want.Storage.MaxQueuedBytes = 150, 2048
	require.Equal(t, want, limits("a"))

	require.Len(t, p.workers.hooks, 2)
	a, b := p.workers.hooks[0], p.workers.hooks[1]
	require.True(t, a.Held())
	require.NoError(t, p.workers.start(t.Context(), true))
	defer p.workers.stop()
	require.False(t, a.Held())
	require.True(t, a.AllowSubscription(99))
	require.False(t, a.AllowSubscription(100))
	for i := range 50 {
		require.True(t, a.AllowPublish("device"), "publish %d", i)
	}
	require.False(t, a.AllowPublish("device"))
	// The third slot receives 166 of 500, even when no other node is up.
	for i := 50; i < 166; i++ {
		require.True(t, a.AllowPublish(fmt.Sprint(i)))
	}
	require.False(t, a.AllowPublish("other"))
	require.True(t, b.AllowPublish("device"))
	a.OnDelivery(1_000_000_000)
	require.True(t, a.Held())
	require.False(t, b.Held())
	g := p.opts.Guardrails
	require.Equal(t, tenant.Enforce, g.Mode)
	require.Equal(t, tenant.Rate{PerSecond: 0.5, Burst: 5}, g.ClientConnects)
	require.Equal(t, 10*time.Minute, g.IdleTimeout)
	require.Equal(t, []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute, 10 * time.Minute, 30 * time.Minute}, g.Cooldowns)
	for range 999 {
		require.Equal(t, mqtt.Allow, b.AdmitPacket("b", "device", packets.Publish, 10).Action)
	}
	require.Equal(t, mqtt.Disconnect, b.AdmitPacket("b", "device", packets.Publish, 10).Action)
}

func TestHelmTenantPolicyValidation(t *testing.T) {
	ns := "namespaces.existingSecret=tenants,namespaces.peerTLSSecret=tls"
	base := renderTenantChart(t, true, "--set", ns)
	require.NotContains(t, string(base), "tenant-policy")
	require.NotContains(t, string(base), "MQTT_TENANT_LEDGER_URL")
	renderTenantChart(t, false, "--set", "auth.allowAll=true,tenantPolicy.enabled=true")
	for _, value := range []string{
		"limits.maxClients=-1", "limits.receiveMaximum=65536", "limits.maxQueuedBytes=1",
		"usage.monthlyBytesOut=0", "guardrails.mode=typo", "guardrails.idleTimeout=10m",
		"guardrails.mode=enforce,tenantPolicy.guardrails.sustainedPerSecond=3",
		"guardrails.mode=enforce,tenantPolicy.guardrails.tenantBytes.perSecond=3,tenantPolicy.guardrails.tenantBytes.burst=2",
		"guardrails.mode=observe,tenantPolicy.guardrails.clientConnects.perSecond=0,tenantPolicy.guardrails.clientConnects.burst=5",
		"guardrails.mode=observe,tenantPolicy.guardrails.unknown=true", "ledgerSecret=ledger",
	} {
		renderTenantChart(t, false, "--set", ns+",tenantPolicy.enabled=true,tenantPolicy."+value)
	}
	out := renderTenantChart(t, true, "--set", ns+",tenantPolicy.enabled=true,tenantPolicy.ledgerSecret=ledger,namespaces.statePrefix=group",
		"--set", "tenantPolicy.usage.monthlyBytesOut=0,plainMQTT.enabled=false,websocket.enabled=true")
	for _, value := range []string{"-mqtt=", "-tenant-members=3", "MQTT_TENANT_LEDGER_URL", "MQTT_STATE_PREFIX", `"monthlyBytesOut":0`} {
		require.Contains(t, string(out), value)
	}
	require.NotContains(t, string(out), "MQTT_VALKEY_URL")
	require.NotContains(t, string(out), "ledgerSecret")
}

func TestTenantPolicyInvalid(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := &config{NodeName: "release-0", TenantMembers: 3, TenantPolicyFile: filepath.Join(t.TempDir(), "policy.json")}
	for _, node := range []string{"release", "release-3", "release-01", "release-+1", "-1"} {
		cfg.NodeName = node
		_, err := loadTenantPolicy(cfg, logger)
		require.ErrorContains(t, err, "ordinal", node)
	}
	cfg.NodeName = "release-0"
	for _, doc := range []string{
		"null", "{}{}", `{"limits":{"maxClients":-1}}`, `{"limits":{"maxQueuedBytes":1}}`,
		`{"usage":{"monthlyBytesOut":0}}`, `{"usage":{"syncInterval":"0s"}}`, `{"usage":{"syncTimeout":"-1s"}}`,
		`{"usage":{"maxSyncAge":"4s"}}`, `{"guardrails":{"mode":"enforce","writeTimeout":"bad"}}`,
		`{"guardrails":{"mode":"enforce","sustainedPerSec":2}}`, `{"guardrails":{"mode":"enabled"}}`,
		`{"guardrails":{"mode":"off","eventBuffer":1}}`, `{"guardrails":{"mode":"enforce","cooldowns":["2s"],"resetAfter":"3s"}}`,
	} {
		require.NoError(t, os.WriteFile(cfg.TenantPolicyFile, []byte(doc), 0600))
		_, err := loadTenantPolicy(cfg, logger)
		require.Error(t, err, doc)
	}
	cfg.NamespaceFile = filepath.Join(t.TempDir(), "tenants.json")
	require.NoError(t, os.WriteFile(cfg.NamespaceFile, []byte(`{"tenants":[{"id":"a","generation":1,"users":[{"username":"a","password":"a"}]}]}`), 0600))
	for _, doc := range []string{
		`{"limits":{"maxSubscriptions":-1}}`,
		`{"guardrails":{"mode":"enforce","sustainedPerSecond":1}}`,
		`{"guardrails":{"mode":"observe","clientBytes":{"perSecond":1}}}`,
		`{"guardrails":{"mode":"enforce","tenantDeliveryBytes":{"perSecond":1,"burst":2}}}`,
	} {
		require.NoError(t, os.WriteFile(cfg.TenantPolicyFile, []byte(doc), 0600))
		p, err := loadTenantPolicy(cfg, logger)
		require.NoError(t, err)
		_, err = configuredServer(cfg, logger, p)
		require.ErrorIs(t, err, tenant.ErrInvalidOptions)
	}
}

func TestTenantPolicyObserve(t *testing.T) {
	cfg := &config{NodeName: "release-0", TenantMembers: 3, TenantPolicyFile: filepath.Join(t.TempDir(), "policy.json")}
	require.NoError(t, os.WriteFile(cfg.TenantPolicyFile, []byte(`{
		"guardrails":{"mode":"observe","subscriptionChanges":{"perSecond":2,"burst":5},
			"tenantDeliveryBytes":{"perSecond":60,"burst":300},"maxDeliveryWait":"50ms",
			"storeTimeout":"250ms","writeTimeout":"2s","immediatePerSecond":1}
	}`), 0600))
	p, err := loadTenantPolicy(cfg, slog.Default())
	require.NoError(t, err)
	require.Nil(t, p.opts.Allowance)
	require.Equal(t, &tenant.Guardrails{
		Mode: tenant.Observe, SubscriptionChanges: tenant.Rate{PerSecond: 2, Burst: 5},
		TenantDeliveryBytes: tenant.Rate{PerSecond: 60, Burst: 300}, MaxDeliveryWait: 50 * time.Millisecond,
		StoreTimeout: 250 * time.Millisecond, WriteTimeout: 2 * time.Second, ImmediatePerSecond: 1,
	}, p.opts.Guardrails)
}

func TestTenantPolicyFlags(t *testing.T) {
	env := map[string]string{"MQTT_NODE_NAME": "test-0", "MQTT_NAMESPACE_FILE": "tenants.json",
		"MQTT_GOSSIP_KEY": base64.StdEncoding.EncodeToString(make([]byte, 32)), "MQTT_PEER_TLS_DIR": "certs"}
	for _, args := range [][]string{{"-tenant-members=3"}, {"-tenant-policy-file=policy.json"}, {"-tenant-policy-file=policy.json", "-tenant-members=-1"}} {
		_, err := parseConfig(args, envOf(env))
		require.Error(t, err)
	}
	env["MQTT_TENANT_POLICY_FILE"], env["MQTT_TENANT_MEMBERS"] = "policy.json", "3"
	env["MQTT_TENANT_LEDGER_URL"] = "redis://example.invalid:6379"
	_, err := parseConfig(nil, envOf(env))
	require.ErrorContains(t, err, "MQTT_STATE_PREFIX")
	env["MQTT_STATE_PREFIX"] = "test"
	cfg, err := parseConfig(nil, envOf(env))
	require.NoError(t, err)
	require.Equal(t, 3, cfg.TenantMembers)
	require.Equal(t, "policy.json", cfg.TenantPolicyFile)
	delete(env, "MQTT_NAMESPACE_FILE")
	env["MQTT_ALLOW_ALL"] = "true"
	_, err = parseConfig(nil, envOf(env))
	require.ErrorContains(t, err, "namespace file")
}
