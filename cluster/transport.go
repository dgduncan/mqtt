// SPDX-License-Identifier: MIT

package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"
)

func (o Options) listen(addr string) (net.Listener, error) {
	if o.PeerTLS != nil {
		t := o.PeerTLS
		if t.ClientAuth != tls.RequireAndVerifyClientCert || t.ClientCAs == nil || t.RootCAs == nil || t.InsecureSkipVerify || t.ServerName == "" || len(t.Certificates) == 0 {
			return nil, errors.New("peer TLS requires mutual authentication, a dedicated CA, a certificate and a server name")
		}
		return tls.Listen("tcp", addr, t)
	}
	return net.Listen("tcp", addr)
}

func dialPeer(ctx context.Context, addr string, timeout time.Duration, conf *tls.Config) (net.Conn, error) {
	d := &net.Dialer{Timeout: timeout}
	if conf == nil {
		return d.DialContext(ctx, "tcp", addr)
	}
	return (&tls.Dialer{NetDialer: d, Config: conf}).DialContext(ctx, "tcp", addr)
}
