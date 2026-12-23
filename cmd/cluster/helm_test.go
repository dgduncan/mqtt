// SPDX-License-Identifier: MIT

package main

import (
	"os/exec"
	"path/filepath"
	"testing"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestHelmClientFrom(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is required to render the chart")
	}
	type rule struct {
		From  []map[string]any
		Ports []struct{ Port int }
	}
	render := func(sources string) []rule {
		t.Helper()
		args := []string{"template", "sample", "../../deploy/helm/mochi-cluster",
			"--show-only", "templates/policy.yaml",
			"--set", "auth.allowAll=true,podDisruptionBudget.enabled=false,cluster.gossipKey.existingSecret=gossip",
			"--set", "tls.enabled=yes,tls.secretName=cert,websocket.enabled=yes,service.ports.mqtt=2883"}
		if sources != "" {
			args = append(args, "--set-json", "networkPolicy.clientFrom="+sources)
		}
		out, err := exec.Command("helm", args...).CombinedOutput()
		require.NoError(t, err, "%s", out)
		var policy struct {
			Spec struct{ Ingress []rule }
		}
		require.NoError(t, yaml.Unmarshal(out, &policy))
		return policy.Spec.Ingress
	}

	open := render("")
	require.Len(t, open, 3)
	require.Nil(t, open[1].From)
	require.Equal(t, []struct{ Port int }{{1883}, {8883}, {1882}}, open[1].Ports)
	require.Equal(t, []rule{open[0], open[2]}, render("[]"))

	restricted := render(`[{"podSelector":{"matchLabels":{"instance":"{{ .Release.Name }}"}}},{"ipBlock":{"cidr":"192.0.2.0/24"}}]`)
	// Only the client rule's sources should change.
	open[1].From = []map[string]any{
		{"podSelector": map[string]any{"matchLabels": map[string]any{"instance": "sample"}}},
		{"ipBlock": map[string]any{"cidr": "192.0.2.0/24"}},
	}
	require.Equal(t, open, restricted)
}

// TestHelmListeners checks the broker's actual listeners. Removing a port from
// the Service alone would still leave the broker listening on the pod IP.
func TestHelmListeners(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is required to render the chart")
	}
	for _, tc := range []struct {
		name, settings string
		plain, tls, ws bool
		wantError      string
	}{
		{"defaults", "", true, false, false, ""},
		{"explicit no with secret", "tls.enabled=no,tls.secretName=cert", true, false, false, ""},
		{"TLS only", "tls.enabled=yes,tls.secretName=cert,plainMQTT.enabled=no", false, true, false, ""},
		{"both", "tls.enabled=true,tls.secretName=cert", true, true, false, ""},
		{"WebSocket only", "plainMQTT.enabled=false,websocket.enabled=true", false, false, true, ""},
		{"TLS and WebSocket", "tls.enabled=true,tls.secretName=cert,plainMQTT.enabled=false,websocket.enabled=yes", false, true, true, ""},
		{"missing secret", "tls.enabled=yes", false, false, false, "tls.enabled needs tls.secretName"},
		{"invalid switch", "tls.enabled=maybe", false, false, false, "tls.enabled must be"},
		{"no listeners", "tls.enabled=no,plainMQTT.enabled=no,websocket.enabled=no", false, false, false, "enable at least one"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"template", "test", "../../deploy/helm/mochi-cluster",
				"--show-only", "templates/statefulset.yaml",
				"--set", "auth.allowAll=true,cluster.gossipKey.existingSecret=gossip"}
			if tc.settings != "" {
				args = append(args, "--set", tc.settings)
			}
			out, err := exec.Command("helm", args...).CombinedOutput()
			if tc.wantError != "" {
				require.Error(t, err)
				require.Contains(t, string(out), tc.wantError)
				return
			}
			require.NoError(t, err, "%s", out)

			var sts struct {
				Spec struct {
					Template struct {
						Spec struct {
							Containers []struct {
								Args []string
								Env  []struct{ Name, Value string }
							}
						}
					}
				}
			}
			require.NoError(t, yaml.Unmarshal(out, &sts))
			require.Len(t, sts.Spec.Template.Spec.Containers, 1)
			container := sts.Spec.Template.Spec.Containers[0]
			env := make(map[string]string)
			for _, e := range container.Env {
				env[e.Name] = e.Value
			}
			env["MQTT_NODE_NAME"] = "test-0"
			cfg, err := parseConfig(container.Args, envOf(env))
			require.NoError(t, err)

			// Bind only to ephemeral loopback ports and substitute a test Secret.
			if cfg.MQTTAddr != "" {
				require.Equal(t, ":1883", cfg.MQTTAddr)
				cfg.MQTTAddr = "127.0.0.1:0"
			}
			if cfg.TLSCertFile != "" {
				require.Equal(t, ":8883", cfg.TLSAddr)
				require.Equal(t, "/etc/mochi/tls/tls.crt", cfg.TLSCertFile)
				require.Equal(t, "/etc/mochi/tls/tls.key", cfg.TLSKeyFile)
				dir := t.TempDir()
				cfg.TLSCertFile = filepath.Join(dir, "tls.crt")
				cfg.TLSKeyFile = filepath.Join(dir, "tls.key")
				writeCert(t, cfg.TLSCertFile, cfg.TLSKeyFile, "test")
				cfg.TLSAddr = "127.0.0.1:0"
			}
			if cfg.WSAddr != "" {
				require.Equal(t, ":1882", cfg.WSAddr)
				cfg.WSAddr = "127.0.0.1:0"
			}
			server := mqtt.New(nil)
			defer server.Close()
			require.NoError(t, addListeners(server, cfg))
			for id, want := range map[string]bool{"tcp": tc.plain, "tls": tc.tls, "ws": tc.ws} {
				_, found := server.Listeners.Get(id)
				require.Equal(t, want, found, "listener %s", id)
			}
		})
	}
}
