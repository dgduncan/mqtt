// SPDX-License-Identifier: MIT

package mqtt

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/upperz-llc/mqtt/v3/packets"
	"github.com/upperz-llc/mqtt/v3/system"
)

var (
	ErrNamespaceDisabled = errors.New("namespace authentication is disabled")
	ErrNamespaceRequired = errors.New("operation requires a namespace")
	ErrNamespaceInvalid  = errors.New("namespace requires an ID and an ACL")
	ErrNamespaceExists   = errors.New("namespace already registered")
	ErrNamespaceClosed   = errors.New("namespace closed")
	ErrNamespaceHooks    = errors.New("unscoped hooks are incompatible with namespaces")
)

// NamespaceAuthenticator verifies a CONNECT and returns an identity issued by
// the host. It must check credentials before returning a registered handle.
// A client-supplied username, topic or property alone is not proof of identity.
type NamespaceAuthenticator func(cl *Client, connect packets.Packet) (NamespaceIdentity, error)

// NamespaceIdentity is fixed for the lifetime of an authenticated connection.
// The namespace handle identifies one registration, even if its ID is reused.
type NamespaceIdentity struct {
	Namespace *Namespace
	Principal string
}

// NamespaceACL authorizes a subscription filter or delivery (write=false), or
// a publication or will (write=true). Callbacks must be safe for concurrent use.
type NamespaceACL func(identity NamespaceIdentity, clientID, topic string, write bool) bool

// NamespaceScope identifies a tenant incarnation across brokers and restarts.
// The host must persist and increase Generation when replacing a tenant.
type NamespaceScope struct {
	ID         string `json:"id"`
	Generation uint64 `json:"generation"`
}

func (s NamespaceScope) Valid() bool {
	return s.ID != "" && utf8.ValidString(s.ID) && s.Generation != 0
}

// NamespaceLimits are shared across the Raft group. Zero means unlimited.
type NamespaceLimits struct {
	MaxClients  uint64        `json:"max_clients,omitempty"`
	MaxSessions uint64        `json:"max_sessions,omitempty"`
	Storage     StorageLimits `json:"storage,omitzero"`
}

// NamespaceCoordinator supplies a private hook per broker view. Only the
// embedding application should install a coordinator, before serving traffic.
// BindNamespace and UnbindNamespace must not reenter the namespace registry.
type NamespaceCoordinator interface {
	Hook
	NamespaceServer() *Server
	BindNamespace(*Namespace, *Server) Hook
	UnbindNamespace(*Namespace)
	NamespaceReady(NamespaceScope) bool
}

// Namespaced reports whether this server requires namespace authentication.
func (s *Server) Namespaced() bool { return s.namespaces != nil }

// Namespace is a host-owned handle to isolated in-memory MQTT state. Use the
// pointer returned by RegisterNamespace. A closed handle cannot be reused.
type Namespace struct {
	id          string
	generation  uint64
	limits      NamespaceLimits
	acl         atomic.Pointer[NamespaceACL]
	hook        NamespaceHook
	registry    *namespaceRegistry
	view        *Server              // guarded by registry.mu, nil once draining
	connections map[*Client]struct{} // guarded by registry.mu
	users       sync.WaitGroup
	drained     chan struct{}
}

// namespaceRegistry holds only lifecycle state. Packet routing never takes mu.
type namespaceRegistry struct {
	authenticate NamespaceAuthenticator
	mu           sync.Mutex
	active       map[string]*Namespace
	last         map[string]uint64
	coordinator  NamespaceCoordinator
	pending      map[*Client]struct{} // reading/authenticating CONNECT
	closed       bool
}

// RegisterNamespace allocates an independent set of indexes. The private Server
// view reuses packet processing without starting listeners, timers or workers.
func (s *Server) RegisterNamespace(id string, acl NamespaceACL) (*Namespace, error) {
	return s.registerNamespace(NamespaceScope{ID: id}, acl, NamespaceLimits{}, nil)
}

// RegisterNamespaceScope installs the same explicit generation and limits on
// each member. Reusing a retired generation is rejected.
func (s *Server) RegisterNamespaceScope(scope NamespaceScope, acl NamespaceACL, limits NamespaceLimits) (*Namespace, error) {
	if !scope.Valid() {
		return nil, ErrNamespaceInvalid
	}
	return s.registerNamespace(scope, acl, limits, nil)
}

// RegisterNamespaceWithHook installs a scoped policy and usage hook before
// publishing the handle to the authenticator or cluster coordinator.
func (s *Server) RegisterNamespaceWithHook(scope NamespaceScope, acl NamespaceACL, limits NamespaceLimits, hook NamespaceHook) (*Namespace, error) {
	if !scope.Valid() || hook == nil || hook.Scope() != scope {
		return nil, ErrNamespaceInvalid
	}
	if provider, ok := hook.(interface{ NamespaceStorageLimits() StorageLimits }); ok {
		if storage := provider.NamespaceStorageLimits(); storage != (StorageLimits{}) {
			if limits.Storage != (StorageLimits{}) && limits.Storage != storage {
				return nil, ErrNamespaceInvalid
			}
			limits.Storage = storage
		}
	}
	return s.registerNamespace(scope, acl, limits, hook)
}

func (s *Server) registerNamespace(scope NamespaceScope, acl NamespaceACL, limits NamespaceLimits, hook NamespaceHook) (*Namespace, error) {
	id := scope.ID
	r := s.namespaces
	if r == nil {
		return nil, ErrNamespaceDisabled
	}
	if id == "" || !utf8.ValidString(id) || acl == nil || !limits.Storage.Valid() {
		return nil, ErrNamespaceInvalid
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrNamespaceClosed
	}
	if _, ok := r.active[id]; ok {
		return nil, ErrNamespaceExists
	}
	if scope.Generation == 0 {
		scope.Generation = r.last[id] + 1
	}
	if scope.Generation <= r.last[id] {
		return nil, ErrNamespaceInvalid
	}
	n := &Namespace{
		generation:  scope.Generation,
		hook:        hook,
		limits:      limits,
		id:          id,
		registry:    r,
		drained:     make(chan struct{}),
		connections: make(map[*Client]struct{}),
	}
	n.acl.Store(&acl)
	v := &Server{
		Options:   s.Options,
		Log:       s.Log.With("namespace", id),
		hooks:     &Hooks{Log: s.Log},
		Clients:   NewClients(),
		Topics:    NewTopicsIndex(),
		Info:      &system.Info{Version: Version, Started: time.Now().Unix()},
		loop:      &loop{willDelayed: packets.NewPackets()},
		namespace: n,
	}
	if hook != nil {
		if err := v.AddHook(&namespaceEvents{events: hook}, nil); err != nil {
			return nil, err
		}
	}
	if s.Options.InlineClient {
		v.inlineClient = v.NewClient(nil, LocalListener, InlineClientId, true)
	}
	if r.coordinator != nil {
		if err := v.bindCoordinator(r.coordinator); err != nil {
			r.coordinator.UnbindNamespace(n)
			v.hooks.Stop()
			return nil, err
		}
	}
	r.last[id] = scope.Generation
	n.view = v
	r.active[id] = n
	return n, nil
}

// ID returns the opaque identifier assigned by the host.
func (n *Namespace) ID() string { return n.id }

// Scope returns the incarnation assigned at registration.
func (n *Namespace) Scope() NamespaceScope {
	return NamespaceScope{ID: n.id, Generation: n.generation}
}

// Limits returns the configured cross-member session limits.
func (n *Namespace) Limits() NamespaceLimits { return n.limits }

func (s *Server) attachCoordinator(h Hook, config any) error {
	r := s.namespaces
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := h.(NamespaceCoordinator)
	if !ok || c.NamespaceServer() != s || r.coordinator != nil || r.closed || len(r.pending) != 0 {
		return ErrNamespaceHooks
	}
	for _, n := range r.active {
		if n.view == nil || len(n.connections) != 0 || n.view.Clients.Len() != 0 {
			return ErrNamespaceHooks
		}
		if n.limits.Storage != (StorageLimits{}) && !supportsStorage(c) {
			return ErrNamespaceStorage
		}
	}
	if err := s.installHook(h, config); err != nil {
		return err
	}
	r.coordinator = c
	for _, n := range r.active {
		if err := n.view.bindCoordinator(c); err != nil {
			return err
		}
	}
	return nil
}

// closing distinguishes administrative removal from an unexpected transport
// failure when deciding whether to publish a will.
func (n *Namespace) closing() bool {
	r := n.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closed || n.view == nil
}

// acquire pins the current registration until the operation releases it.
func (n *Namespace) acquire() (*Server, error) {
	r := n.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.active[n.id] != n || n.view == nil {
		return nil, ErrNamespaceClosed
	}
	if !n.storageReady() || r.coordinator != nil && !r.coordinator.NamespaceReady(n.Scope()) {
		return nil, packets.ErrServerUnavailable
	}
	n.users.Add(1)
	return n.view, nil
}

// SetACL replaces the local policy for subsequent checks. To revoke access
// across a cluster, suspend first, update all members and then resume.
func (n *Namespace) SetACL(acl NamespaceACL) error {
	if acl == nil {
		return ErrNamespaceInvalid
	}
	r := n.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.active[n.id] != n || n.view == nil {
		return ErrNamespaceClosed
	}
	n.acl.Store(&acl)
	return nil
}

// InjectPacket processes a trusted host packet with this namespace's inline
// client, preserving MQTT properties such as response topics.
func (n *Namespace) InjectPacket(pk packets.Packet) error {
	v, err := n.acquire()
	if err != nil {
		return err
	}
	defer n.users.Done()
	if v.inlineClient == nil {
		return ErrInlineClientNotEnabled
	}
	return v.InjectPacket(v.inlineClient, pk)
}

// DeliverLocal delivers a previously processed packet only to local subscribers.
func (n *Namespace) DeliverLocal(pk packets.Packet, opts DeliverOptions) error {
	v, err := n.acquire()
	if err != nil {
		return err
	}
	defer n.users.Done()
	v.DeliverLocal(pk, opts)
	return nil
}

// CancelDelayedWill cancels an offline client's pending will on this member.
func (n *Namespace) CancelDelayedWill(id string) (bool, error) {
	v, err := n.acquire()
	if err != nil {
		return false, err
	}
	defer n.users.Done()
	return v.CancelDelayedWill(id), nil
}

// Publish is the trusted, namespace-local equivalent of Server.Publish.
// Like other inline operations it bypasses the network client's ACL.
func (n *Namespace) Publish(topic string, payload []byte, retain bool, qos byte) error {
	v, err := n.acquire()
	if err != nil {
		return err
	}
	defer n.users.Done()
	return v.Publish(topic, payload, retain, qos)
}

// Subscribe installs a trusted inline handler within this namespace.
func (n *Namespace) Subscribe(filter string, id int, handler InlineSubFn) error {
	v, err := n.acquire()
	if err != nil {
		return err
	}
	defer n.users.Done()
	return v.Subscribe(filter, id, handler)
}

// Unsubscribe removes a namespace-local inline handler.
func (n *Namespace) Unsubscribe(filter string, id int) error {
	v, err := n.acquire()
	if err != nil {
		return err
	}
	defer n.users.Done()
	return v.Unsubscribe(filter, id)
}

// Stats returns a snapshot of this namespace's in-memory counters.
func (n *Namespace) Stats() (*system.Info, error) {
	v, err := n.acquire()
	if err != nil {
		return nil, err
	}
	defer n.users.Done()
	info := v.Info.Clone()
	info.Time = time.Now().Unix()
	info.Uptime = info.Time - info.Started
	info.ClientsTotal = int64(v.Clients.Len())
	info.ClientsDisconnected = max(0, info.ClientsTotal-info.ClientsConnected)
	info.Retained = int64(v.Topics.Retained.Len())
	return info, nil
}

// Close stops new admissions, disconnects clients and discards all namespace
// state. It waits for current operations, so call it outside broker callbacks.
func (n *Namespace) Close() error {
	r := n.registry
	r.mu.Lock()
	if r.active[n.id] != n {
		r.mu.Unlock()
		return nil
	}
	if n.view == nil {
		r.mu.Unlock()
		<-n.drained
		return nil
	}
	v := n.view
	n.view = nil
	clients := make([]*Client, 0, len(n.connections))
	for cl := range n.connections {
		clients = append(clients, cl)
	}
	r.mu.Unlock()

	for _, cl := range clients {
		_ = cl.Net.Conn.Close() // unblock reads and pending writes
	}
	n.users.Wait()
	v.hooks.Stop()
	r.mu.Lock()
	if r.coordinator != nil {
		r.coordinator.UnbindNamespace(n)
	}
	delete(r.active, n.id)
	close(n.drained)
	r.mu.Unlock()
	return nil
}

// track accounts for half-open connections so shutdown also interrupts clients
// which have not sent CONNECT. No new work can start after shutdown begins.
func (s *Server) track(cl *Client) bool {
	r := s.namespaces
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	s.Listeners.ClientsWg.Add(1)
	r.pending[cl] = struct{}{}
	return true
}

func (s *Server) untrack(cl *Client) {
	r := s.namespaces
	r.mu.Lock()
	defer r.mu.Unlock()
	if n := cl.identity.Namespace; n != nil {
		delete(n.connections, cl)
		atomic.AddInt64(&s.Info.ClientsConnected, -1)
		n.users.Done()
	} else {
		delete(r.pending, cl)
	}
}

func (s *Server) bindNamespace(cl *Client, pk packets.Packet) (*Server, packets.Code) {
	r := s.namespaces
	if pk.Properties.AuthenticationMethod != "" || len(pk.Properties.AuthenticationData) > 0 {
		return nil, packets.ErrBadAuthenticationMethod
	}
	identity, err := r.authenticate(cl, pk)
	n := identity.Namespace
	if observe := s.Options.OnNamespaceAuth; observe != nil {
		event := NamespaceAuthEvent{Remote: cl.Net.Remote}
		if err == nil && n != nil && identity.Principal != "" {
			event.Scope = n.Scope()
			event.Authenticated = true
		}
		observe(event)
	}
	if err != nil || n == nil || identity.Principal == "" {
		return nil, packets.ErrBadUsernameOrPassword
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.active[n.id] != n || n.view == nil {
		return nil, packets.ErrBadUsernameOrPassword
	}
	if !n.storageReady() || r.coordinator != nil && !r.coordinator.NamespaceReady(n.Scope()) {
		return nil, packets.ErrServerUnavailable
	}
	if atomic.LoadInt64(&s.Info.ClientsConnected) >= s.Options.Capabilities.MaximumClients {
		if cl.Properties.ProtocolVersion < 5 {
			return nil, packets.ErrServerUnavailable
		}
		return nil, packets.ErrServerBusy
	}

	n.users.Add(1)
	delete(r.pending, cl)
	n.connections[cl] = struct{}{}
	connected := atomic.AddInt64(&s.Info.ClientsConnected, 1)
	if connected > atomic.LoadInt64(&s.Info.ClientsMaximum) {
		atomic.StoreInt64(&s.Info.ClientsMaximum, connected)
	}
	cl.identity = identity
	cl.ops.hooks = n.view.hooks
	cl.ops.info = n.view.Info
	cl.ops.log = n.view.Log
	return n.view, packets.CodeSuccess
}

func (s *Server) checkACL(cl *Client, topic string, write bool) bool {
	if n := s.namespace; n != nil {
		return cl.identity.Namespace == n && (*n.acl.Load())(cl.identity, cl.ID, topic, write)
	}
	return s.hooks.OnACLCheck(cl, topic, write)
}

func (r *namespaceRegistry) snapshot() []*Namespace {
	r.mu.Lock()
	defer r.mu.Unlock()
	ns := make([]*Namespace, 0, len(r.active))
	for _, n := range r.active {
		ns = append(ns, n)
	}
	return ns
}

func (s *Server) maintain(fn func(*Server, int64)) {
	now := time.Now().Unix()
	if s.namespaces == nil {
		fn(s, now)
		return
	}
	for _, n := range s.namespaces.snapshot() {
		if v, err := n.acquire(); err == nil {
			fn(v, now)
			n.users.Done()
		}
	}
}

func (r *namespaceRegistry) shutdown() {
	r.mu.Lock()
	r.closed = true
	pending := make([]*Client, 0, len(r.pending))
	for cl := range r.pending {
		pending = append(pending, cl)
	}
	r.mu.Unlock()
	for _, cl := range pending {
		_ = cl.Net.Conn.Close()
	}
	for _, n := range r.snapshot() {
		_ = n.Close()
	}
}
