// SPDX-License-Identifier: MIT

// A single in-memory broker with two independent MQTT namespaces. The demo
// uses plaintext MQTT. Use a TLS listener for real credentials.
package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"

	mqtt "github.com/upperz-llc/mqtt/v3"
	"github.com/upperz-llc/mqtt/v3/listeners"
	"github.com/upperz-llc/mqtt/v3/packets"
)

type account struct {
	password  string
	namespace *mqtt.Namespace
}

func main() {
	accounts := map[string]*account{
		"alpha": {password: os.Getenv("MQTT_ALPHA_PASSWORD")},
		"beta":  {password: os.Getenv("MQTT_BETA_PASSWORD")},
	}
	if accounts["alpha"].password == accounts["beta"].password {
		log.Fatal("configure distinct MQTT_ALPHA_PASSWORD and MQTT_BETA_PASSWORD")
	}

	// Populate the host's credential index before opening the listener.
	s := mqtt.New(&mqtt.Options{
		AuthenticateNamespace: func(_ *mqtt.Client, pk packets.Packet) (mqtt.NamespaceIdentity, error) {
			user := string(pk.Connect.Username)
			a := accounts[user]
			if a == nil || subtle.ConstantTimeCompare(pk.Connect.Password, []byte(a.password)) != 1 {
				return mqtt.NamespaceIdentity{}, errors.New("invalid credentials")
			}
			return mqtt.NamespaceIdentity{Namespace: a.namespace, Principal: user}, nil
		},
	})
	for name, a := range accounts {
		if a.password == "" {
			log.Fatalf("missing password for %s", name)
		}
		// Each demo principal may access all topics in its own namespace.
		ns, err := s.RegisterNamespace("tenant-"+name, func(id mqtt.NamespaceIdentity, clientID, topic string, write bool) bool {
			return id.Principal == name
		})
		if err != nil {
			log.Fatal(err)
		}
		a.namespace = ns
	}

	addr := os.Getenv("MQTT_ADDR")
	if addr == "" {
		addr = "127.0.0.1:1883"
	}
	if err := s.AddListener(listeners.NewTCP(listeners.Config{ID: "mqtt", Address: addr})); err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := s.Serve(); err != nil {
		log.Fatal(err)
	}
	<-ctx.Done()
	if err := s.Close(); err != nil {
		log.Fatal(err)
	}
}
