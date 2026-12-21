// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	mqtt "github.com/dgduncan/mqtt/v3"
	"github.com/dgduncan/mqtt/v3/cluster"
	"github.com/dgduncan/mqtt/v3/packets"
	"github.com/go-redis/redis/v8"
)

type tenantConfig struct {
	mqtt.NamespaceScope
	mqtt.NamespaceLimits
	Users []tenantUser `json:"users"`
}

type tenantUser struct {
	Username string   `json:"username"`
	Password string   `json:"password"`
	ClientID string   `json:"client_id,omitempty"`
	Read     []string `json:"read"`
	Write    []string `json:"write"`
	ns       *mqtt.Namespace
}

type tenantCredentials map[string]*tenantUser

func (users tenantCredentials) authenticate(cl *mqtt.Client, pk packets.Packet) (mqtt.NamespaceIdentity, error) {
	u := users[string(pk.Connect.Username)]
	if u == nil || u.ClientID != "" && u.ClientID != cl.ID || subtle.ConstantTimeCompare(pk.Connect.Password, []byte(u.Password)) != 1 {
		return mqtt.NamespaceIdentity{}, packets.ErrBadUsernameOrPassword
	}
	return mqtt.NamespaceIdentity{Namespace: u.ns, Principal: u.Username}, nil
}

// Check containment of the requested filter as well as checking individual
// deliveries. A narrower grant must never authorize a wider wildcard.
func permits(grant, topic string) bool {
	if strings.HasPrefix(topic, "$") && !strings.HasPrefix(grant, "$") {
		return false
	}
	g, r := strings.Split(grant, "/"), strings.Split(topic, "/")
	for i, part := range g {
		if part == "#" {
			return true
		}
		if i >= len(r) || r[i] == "#" || part != "+" && part != r[i] {
			return false
		}
	}
	return len(g) == len(r)
}

func (users tenantCredentials) authorize(id mqtt.NamespaceIdentity, clientID, topic string, write bool) bool {
	u := users[id.Principal]
	if u == nil || u.ns != id.Namespace || u.ClientID != "" && u.ClientID != clientID {
		return false
	}
	filters := u.Read
	if write {
		filters = u.Write
	} else if mqtt.IsSharedFilter(topic) {
		parts := strings.SplitN(topic, "/", 3)
		if len(parts) != 3 {
			return false
		}
		topic = parts[2]
	}
	for _, f := range filters {
		if permits(f, topic) {
			return true
		}
	}
	return false
}

func configuredServer(cfg *config, logger *slog.Logger) (*mqtt.Server, error) {
	options := &mqtt.Options{InlineClient: true, Logger: logger}
	if cfg.NamespaceFile == "" {
		s := mqtt.New(options)
		return s, addAuth(s, cfg)
	}
	file, err := os.Open(cfg.NamespaceFile)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var doc struct {
		Tenants []tenantConfig `json:"tenants"`
	}
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&doc); err != nil {
		return nil, err
	}
	if decoder.Decode(new(any)) != io.EOF || len(doc.Tenants) == 0 {
		return nil, errors.New("expected one nonempty tenant configuration")
	}
	users := make(tenantCredentials)
	options.AuthenticateNamespace = users.authenticate
	s := mqtt.New(options)
	for _, t := range doc.Tenants {
		if len(t.Users) == 0 {
			return nil, errors.New("tenant needs at least one user")
		}
		ns, err := s.RegisterNamespaceScope(t.NamespaceScope, users.authorize, t.NamespaceLimits)
		if err != nil {
			return nil, err
		}
		for i := range t.Users {
			u := &t.Users[i]
			if u.Username == "" || u.Password == "" || users[u.Username] != nil {
				return nil, errors.New("tenant credentials must be nonempty and usernames globally unique")
			}
			for _, filters := range [][]string{u.Read, u.Write} {
				for _, f := range filters {
					if !mqtt.IsValidFilter(f, false) || mqtt.IsSharedFilter(f) {
						return nil, errors.New("invalid tenant ACL filter")
					}
				}
			}
			u.ns = ns
			users[u.Username] = u
		}
	}
	return s, nil
}

func peerTLS(dir string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid peer CA")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, ServerName: "mqtt-peer"}, nil
}

func configureStorage(ctx context.Context, cfg *config, opts *cluster.Options) (func(), error) {
	var raftDB io.Closer
	var db *redis.Client
	closeAll := func() {
		if db != nil {
			_ = db.Close()
		}
		if raftDB != nil {
			_ = raftDB.Close()
		}
	}
	if cfg.DataDir != "" {
		var err error
		raftDB, err = cluster.OpenRaftStore(cfg.DataDir, opts, cfg.NamespaceFile != "")
		if err != nil {
			return nil, err
		}
	}
	if cfg.ValkeyURL != "" {
		o, err := redis.ParseURL(cfg.ValkeyURL)
		if err != nil {
			closeAll()
			return nil, errors.New("invalid MQTT_VALKEY_URL")
		}
		db = redis.NewClient(o)
		if err = db.Ping(ctx).Err(); err != nil {
			closeAll()
			return nil, err
		}
		opts.StateStore, err = cluster.NewStateStore(db, cfg.StatePrefix)
		if err != nil {
			closeAll()
			return nil, err
		}
	}
	return closeAll, nil
}
