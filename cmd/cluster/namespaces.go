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

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/cluster"
	"github.com/upperz-llc/mqtt/v3/hooks/tenant"
	"github.com/upperz-llc/mqtt/v3/packets"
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

func readConfigFile(path string, dst any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected a single JSON configuration")
	}
	return nil
}

func configuredServer(cfg *config, logger *slog.Logger, policy *tenantPolicy) (*mqtt.Server, error) {
	options := &mqtt.Options{InlineClient: true, Logger: logger}
	if cfg.NamespaceFile == "" {
		s := mqtt.New(options)
		return s, addAuth(s, cfg)
	}
	var doc struct {
		Tenants []tenantConfig `json:"tenants"`
	}
	if err := readConfigFile(cfg.NamespaceFile, &doc); err != nil {
		return nil, err
	}
	if len(doc.Tenants) == 0 {
		return nil, errors.New("expected one nonempty tenant configuration")
	}
	if policy != nil {
		options.Capabilities = policy.Limits.capabilities()
	}
	users := make(tenantCredentials)
	options.AuthenticateNamespace = users.authenticate
	s := mqtt.New(options)
	for _, t := range doc.Tenants {
		if len(t.Users) == 0 {
			return nil, errors.New("tenant needs at least one user")
		}
		ns, err := policy.register(s, t, users.authorize)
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

func openValkey(ctx context.Context, url string) (*redis.Client, error) {
	o, err := redis.ParseURL(url)
	if err != nil {
		return nil, errors.New("invalid Valkey URL")
	}
	db := redis.NewClient(o)
	if err := db.Ping(ctx).Err(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func configureStorage(ctx context.Context, cfg *config, opts *cluster.Options, policy *tenantPolicy) (func(), error) {
	var raftDB io.Closer
	var db, ledgerDB *redis.Client
	closeAll := func() {
		if ledgerDB != nil && ledgerDB != db {
			_ = ledgerDB.Close()
		}
		if db != nil {
			_ = db.Close()
		}
		if raftDB != nil {
			_ = raftDB.Close()
		}
	}
	var err error
	if cfg.DataDir != "" {
		raftDB, err = cluster.OpenRaftStore(cfg.DataDir, opts, cfg.NamespaceFile != "")
		if err != nil {
			return nil, err
		}
	}
	if cfg.ValkeyURL != "" {
		db, err = openValkey(ctx, cfg.ValkeyURL)
		if err != nil {
			closeAll()
			return nil, err
		}
		opts.StateStore, err = cluster.NewStateStore(db, cfg.StatePrefix)
		if err != nil {
			closeAll()
			return nil, err
		}
	}
	if policy != nil && (db != nil || cfg.TenantLedgerURL != "") {
		ledgerDB = db
		if cfg.TenantLedgerURL != "" {
			ledgerDB, err = openValkey(ctx, cfg.TenantLedgerURL)
			if err != nil {
				closeAll()
				return nil, err
			}
		}
		policy.opts.Ledger, err = tenant.NewLedger(ledgerDB, cfg.StatePrefix)
		if err != nil {
			closeAll()
			return nil, err
		}
	}
	return closeAll, nil
}
