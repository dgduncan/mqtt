# Mochi-MQTT Server

<p align="center">
    
![build status](https://github.com/upperz-llc/mqtt/actions/workflows/build.yml/badge.svg) 
[![Coverage Status](https://coveralls.io/repos/github/upperz-llc/mqtt/badge.svg?branch=master&v2)](https://coveralls.io/github/upperz-llc/mqtt?branch=master)
[![Go Report Card](https://goreportcard.com/badge/github.com/upperz-llc/mqtt)](https://goreportcard.com/report/github.com/upperz-llc/mqtt/v3)
[![Go Reference](https://pkg.go.dev/badge/github.com/upperz-llc/mqtt.svg)](https://pkg.go.dev/github.com/upperz-llc/mqtt/v3)
[![contributions welcome](https://img.shields.io/badge/contributions-welcome-brightgreen.svg?style=flat)](https://github.com/upperz-llc/mqtt/issues)

</p>

[English](README.md) | [简体中文](README-CN.md) | [日本語](README-JP.md) | [Translators Wanted!](https://github.com/orgs/mochi-mqtt/discussions/310)

🎆 **mochi-co/mqtt is now part of the new mochi-mqtt organisation.** [Read about this announcement here.](https://github.com/orgs/mochi-mqtt/discussions/271)


### Mochi-MQTT is a fully compliant, embeddable high-performance Go MQTT v5 (and v3.1.1) broker/server

Mochi MQTT is an embeddable [fully compliant](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) MQTT v5 broker server written in Go, designed for the development of telemetry and internet-of-things projects. The server can be used either as a standalone binary or embedded as a library in your own applications, and has been designed to be as lightweight and fast as possible, with great care taken to ensure the quality and maintainability of the project. 

#### What is MQTT?
MQTT stands for [MQ Telemetry Transport](https://en.wikipedia.org/wiki/MQTT). It is a publish/subscribe, extremely simple and lightweight messaging protocol, designed for constrained devices and low-bandwidth, high-latency or unreliable networks ([Learn more](https://mqtt.org/faq)). Mochi MQTT fully implements version 5.0.0 of the MQTT protocol.

#### Mochi-MQTT Features

- Full MQTTv5 Feature Compliance, compatibility for MQTT v3.1.1 and v3.0.0:
    - User and MQTTv5 Packet Properties
    - Topic Aliases
    - Shared Subscriptions
    - Subscription Options and Subscription Identifiers
    - Message Expiry
    - Client Session Expiry
    - Send and Receive QoS Flow Control Quotas
    - Server-side Disconnect and Auth Packets
    - Will Delay Intervals
    - Plus all the original MQTT features of Mochi MQTT v1, such as Full QoS(0,1,2), $SYS topics, retained messages, etc. 
- Developer-centric:
    - Most core broker code is now exported and accessible, for total developer control.
    - Full-featured and flexible Hook-based interfacing system to provide easy 'plugin' development.
    - Direct Packet Injection using special inline client, or masquerade as existing clients.
- Performant and Stable:
    - Our classic trie-based Topic-Subscription model.
    - Client-specific write buffers to avoid issues with slow-reading or irregular client behaviour.
    - Passes all [Paho Interoperability Tests](https://github.com/eclipse/paho.mqtt.testing/tree/master/interoperability) for MQTT v5 and MQTT v3.
    - Over a thousand carefully considered unit test scenarios.
- TCP, Websocket (including SSL/TLS), and $SYS Dashboard listeners.
- Built-in Redis, Badger, Pebble and Bolt Persistence using Hooks (but you can also make your own).
- Built-in Rule-based Authentication and ACL Ledger using Hooks (also make your own).

### Compatibility Notes
Because of the overlap between the v5 specification and previous versions of mqtt, the server can accept both v5 and v3 clients, but note that in cases where both v5 an v3 clients are connected, properties and features provided for v5 clients will be downgraded for v3 clients (such as user properties).

Support for MQTT v3.0.0 and v3.1.1 is considered hybrid-compatibility. Where not specifically restricted in the v3 specification, more modern and safety-first v5 behaviours are used instead - such as expiry for inflight and retained messages, and clients - and quality-of-service flow control limits.

#### When is this repo updated?
Unless it's a critical issue, new releases typically go out over the weekend. 

## Roadmap
- Please [open an issue](https://github.com/upperz-llc/mqtt/issues) to request new features or event hooks!
- Cluster support.
- Enhanced Metrics support.

## Quick Start
### Running the Broker with Go
Mochi MQTT can be used as a standalone broker. Simply checkout this repository and run the [cmd/main.go](cmd/main.go) entrypoint in the [cmd](cmd) folder which will expose tcp (:1883), websocket (:1882), and dashboard (:8080) listeners.

```
cd cmd
go build -o mqtt && ./mqtt
```

### Using Docker
You can now pull and run the [official Mochi MQTT image](https://hub.docker.com/r/mochimqtt/server) from our Docker repo:

```sh
docker pull mochimqtt/server
or
docker run -v $(pwd)/config.yaml:/config.yaml mochimqtt/server 
```

For most use cases, you can use File Based Configuration to configure the server, by specifying a valid `yaml` or `json` config file.

A simple Dockerfile is provided for running the [cmd/main.go](cmd/main.go) Websocket, TCP, and Stats server, using the `allow-all` auth hook. 

```sh
docker build -t mochi:latest .
docker run -p 1883:1883 -p 1882:1882 -p 8080:8080 -v $(pwd)/config.yaml:/config.yaml mochi:latest
```

### Taskfile
Common commands are in [Taskfile.yml](Taskfile.yml), for [Task](https://taskfile.dev) (`brew install go-task`). `task --list` shows them all.

```sh
task run-docker            # standalone server in docker: mqtt on localhost:1883, websocket 1882, stats 1880
task stop-docker

task run-cluster-docker    # three node cluster on Docker Desktop's kubernetes: mqtt on localhost:2883
task stats-cluster         # membership, leader and forwarding stats from every node
task logs-cluster
task restart-cluster       # rolling restart, one node at a time
task stop-cluster-docker

task test                  # also: vet, test-chaos, bench-cluster, smoke
```

`run-cluster-docker` needs Kubernetes enabled in Docker Desktop (Settings > Kubernetes). It always uses the
`docker-desktop` context in `~/.kube/config`, whatever `KUBECONFIG` or the current context is; set
`DOCKER_DESKTOP_KUBECONFIG` or `DOCKER_DESKTOP_CONTEXT` to use another. Pass extra helm arguments with
`HELM_ARGS`, for example `task run-cluster-docker HELM_ARGS="--set replicaCount=5"`.

### File Based Configuration
You can use File Based Configuration with either the Docker image (described above), or by running the build binary with the `--config=config.yaml` or `--config=config.json` parameter.

Configuration files provide a convenient mechanism for easily preparing a server with the most common configurations. You can enable and configure built-in hooks and listeners, and specify server options and compatibilities:

```yaml
listeners:
  - type: "tcp"
    id: "tcp12"
    address: ":1883"
  - type: "ws"
    id: "ws1"
    address: ":1882"
  - type: "sysinfo"
    id: "stats"
    address: ":1880"
hooks:
  auth:
    allow_all: true
options:
  inline_client: true
```

Please review the examples found in [examples/config](examples/config) for all available configuration options.

There are a few conditions to note:
1. If you use file-based configuration, the supported hook types for configuration are currently limited to auth, storage, and debug. Each type of hook can only have one instance.
2. You can only use built in hooks with file-based configuration, as the type and configuration structure needs to be known by the server in order for it to be applied.
3. You can only use built in listeners, for the reasons above.

If you need to implement custom hooks or listeners, please do so using the traditional manner indicated in [cmd/main.go](cmd/main.go).

## Developing with Mochi MQTT
### Importing as a package
Importing Mochi MQTT as a package requires just a few lines of code to get started.
``` go
import (
  "log"

  mqtt "github.com/upperz-llc/mqtt/v3"
  "github.com/upperz-llc/mqtt/v3/hooks/auth"
  "github.com/upperz-llc/mqtt/v3/listeners"
)

func main() {
  // Create signals channel to run server until interrupted
  sigs := make(chan os.Signal, 1)
  done := make(chan bool, 1)
  signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
  go func() {
    <-sigs
    done <- true
  }()

  // Create the new MQTT Server.
  server := mqtt.New(nil)
  
  // Allow all connections.
  _ = server.AddHook(new(auth.AllowHook), nil)
  
  // Create a TCP listener on a standard port.
  tcp := listeners.NewTCP(listeners.Config{ID: "t1", Address: ":1883"})
  err := server.AddListener(tcp)
  if err != nil {
    log.Fatal(err)
  }
  

  go func() {
    err := server.Serve()
    if err != nil {
      log.Fatal(err)
    }
  }()

  // Run server until interrupted
  <-done

  // Cleanup
}
```

Examples of running the broker with various configurations can be found in the [examples](examples) folder. 

#### Network Listeners
The server comes with a variety of pre-packaged network listeners which allow the broker to accept connections on different protocols. The current listeners are:

| Listener                     | Usage                                                                                        |
|------------------------------|----------------------------------------------------------------------------------------------|
| listeners.NewTCP             | A TCP listener                                                                               |
| listeners.NewUnixSock        | A Unix Socket listener                                                                       |
| listeners.NewNet             | A net.Listener listener                                                                      |
| listeners.NewWebsocket       | A Websocket listener                                                                         |
| listeners.NewHTTPStats       | An HTTP $SYS info dashboard                                                                  |
| listeners.NewHTTPHealthCheck | An HTTP healthcheck listener to provide health check responses for e.g. cloud infrastructure |

> Use the `listeners.Listener` interface to develop new listeners. If you do, please let us know!

A `*listeners.Config` may be passed to configure TLS. 

Examples of usage can be found in the [examples](examples) folder or [cmd/main.go](cmd/main.go).


### Native multi-tenancy

A single broker or a [shared cluster](cluster/MULTITENANCY.md) can serve several isolated tenants. The cluster uses a common set of listeners, peer connections and Raft voters. Each tenant has independent session ownership, routing, retained messages, shared subscription groups, delayed wills and connection and session limits. The deployment guide covers the CLI, Helm, Valkey, recovery and the live three-member tests.

The [two-tenant example](examples/namespaces/main.go) serves independent MQTT namespaces on one listener. Run the demo on loopback with disposable passwords. It uses plaintext MQTT.

```sh
MQTT_ALPHA_PASSWORD=demo-a MQTT_BETA_PASSWORD=demo-b go run ./examples/namespaces
```

Connect two clients to `127.0.0.1:1883` as `alpha` and `beta`. Both can use client ID `device-1`, subscribe to `orders/#` and retain different values on `orders/1`. Run `go test -race -run '^TestNamespace' .` for the TCP and lifecycle tests.

**Embedding the broker**

1. Set `Options.AuthenticateNamespace` before calling `mqtt.New`. Leaving it nil preserves the existing single-tenant mode.
2. Call `server.RegisterNamespace(id, acl)` once per tenant. Store the returned handle with the host's credential records. The broker never creates namespaces from MQTT traffic.
3. Authenticate each CONNECT and return `mqtt.NamespaceIdentity{Namespace: handle, Principal: principal}`. Verify credentials and any client ID restrictions in the host. Empty principals, authentication errors, stale handles and handles from another server are rejected before session lookup. Within one namespace the MQTT client ID still owns the session. Restrict which principals can claim that ID when users have different permissions.
4. Supply a concurrency-safe ACL for each namespace. It receives the authenticated identity, original client ID and topic or filter. Writes cover PUBLISH and will authorization at CONNECT. Reads cover subscription filters and message delivery. Network clients retain their original topics, including wildcard and shared subscription syntax.
5. For trusted host operations, enable `Options.InlineClient` and use the handle's `Publish`, `Subscribe` and `Unsubscribe` methods. Inline calls bypass the network ACL. Use `Namespace.Stats()` for tenant counters. The root client and topic indexes contain no tenant sessions or subscriptions. Broker-wide `$SYS` messages stay private.
6. Remove the credential mapping and call `Namespace.Close()` outside broker callbacks to disconnect clients, drain outstanding operations and discard state. Registering the same ID again creates an empty namespace with a new handle. Closing the server drains every namespace.

**Usage and plan limits.** Use the [tenant hook](hooks/tenant/README.md) to meter accepted publishes, subscriber wire bytes, drops and connection time, limit publish rates and subscriptions, and hold new publishes against a shared monthly egress allowance. For the cluster executable, see [configuring tenant policy](cluster/MULTITENANCY.md#tenant-policy) and the [free-tier Helm values](deploy/helm/mochi-cluster/examples/free-tier.yaml).

**Clustered operation.** Register the same explicit `NamespaceScope` and `NamespaceLimits` on each member with `RegisterNamespaceScope`. Install one cluster hook on the root server before serving traffic. Use `Cluster.DeleteNamespace` for distributed deletion. `Namespace.Close` releases a local handle. Shared mode rejects legacy global hooks and MQTT enhanced authentication. See [cluster setup and lifecycle](cluster/MULTITENANCY.md).

## Server Options and Capabilities
A number of configurable options are available which can be used to alter the behaviour or restrict access to certain features in the server.

```go
server := mqtt.New(&mqtt.Options{
  Capabilities: mqtt.Capabilities{
    MaximumSessionExpiryInterval: 3600,
    MaximumClientWritesPending: 3,
    Compatibilities: mqtt.Compatibilities{
      ObscureNotAuthorized: true,
    },
  },
  ClientNetWriteBufferSize: 4096,
  ClientNetReadBufferSize: 4096,
  SysTopicResendInterval: 10,
  InlineClient: false,
})
```

Review the mqtt.Options, mqtt.Capabilities, and mqtt.Compatibilities structs for a comprehensive list of options. `ClientNetWriteBufferSize` and `ClientNetReadBufferSize` can be configured to adjust memory usage per client, based on your needs. The size of `Capabilities.MaximumClientWritesPending` will affect the memory usage of the server. If the number of IoT devices online at the same time is large, and the set value is very large, even if there is no data transmission, the memory usage of the server will increase a lot. The default value is 1024*8, and this parameter can be adjusted according to the actual situation.

### Default Configuration Notes

Some choices were made when deciding the default configuration that need to be mentioned here:

- By default, the value of `server.Options.Capabilities.MaximumMessageExpiryInterval` is set to 86400 (24 hours), in order to prevent exposing the broker to DOS attacks on hostile networks when using the out-of-the-box configuration (as an infinite expiry would allow an infinite number of retained/inflight messages to accumulate). If you are operating in a trusted environment, or you have capacity for a larger retention period, you may wish to override this (set to `0` for no expiry).

## Event Hooks 
A universal event hooks system allows developers to hook into various parts of the server and client life cycle to add and modify functionality of the broker. These universal hooks are used to provide everything from authentication, persistent storage, to debugging tools.

Hooks are stackable - you can add multiple hooks to a server, and they will be run in the order they were added. Some hooks modify values, and these modified values will be passed to the subsequent hooks before being returned to the runtime code.

| Type           | Import                                                                   | Info                                                                       |
|----------------|--------------------------------------------------------------------------|----------------------------------------------------------------------------|
| Access Control | [upperz-llc/mqtt/v3/hooks/auth . AllowHook](hooks/auth/allow_all.go)      | Allow access to all connecting clients and read/write to  all topics.      | 
| Access Control | [upperz-llc/mqtt/v3/hooks/auth . Auth](hooks/auth/auth.go)                | Rule-based access control ledger.                                          | 
| Persistence    | [upperz-llc/mqtt/v3/hooks/storage/bolt](hooks/storage/bolt/bolt.go)       | Persistent storage using [BoltDB](https://dbdb.io/db/boltdb) (deprecated). | 
| Persistence    | [upperz-llc/mqtt/v3/hooks/storage/badger](hooks/storage/badger/badger.go) | Persistent storage using [BadgerDB](https://github.com/dgraph-io/badger).  | 
| Persistence    | [upperz-llc/mqtt/v3/hooks/storage/pebble](hooks/storage/pebble/pebble.go) | Persistent storage using [PebbleDB](https://github.com/cockroachdb/pebble).  | 
| Persistence    | [upperz-llc/mqtt/v3/hooks/storage/redis](hooks/storage/redis/redis.go)    | Persistent storage using [Redis](https://redis.io).                        | 
| Debugging      | [upperz-llc/mqtt/v3/hooks/debug](hooks/debug/debug.go)                    | Additional debugging output to visualise packet flow.                      | 

Many of the internal server functions are now exposed to developers, so you can make your own Hooks by using the above as examples. If you do, please [Open an issue](https://github.com/upperz-llc/mqtt/issues) and let everyone know!

### Access Control 
#### Allow Hook
By default, Mochi MQTT uses a DENY-ALL access control rule. To allow connections, this must overwritten using an Access Control hook. The simplest of these hooks is the `auth.AllowAll` hook, which provides ALLOW-ALL rules to all connections, subscriptions, and publishing. It's also the simplest hook to use:

```go
server := mqtt.New(nil)
_ = server.AddHook(new(auth.AllowHook), nil)
```

> Don't do this if you are exposing your server to the internet or untrusted networks - it should really be used for development, testing, and debugging only.

#### Auth Ledger
The Auth Ledger hook provides a sophisticated mechanism for defining access rules in a struct format. Auth ledger rules come in two forms: Auth rules (connection), and ACL rules (publish subscribe). 

Auth rules have 4 optional criteria and an assertion flag:
| Criteria | Usage | 
| -- | -- |
| Client | client id of the connecting client |
| Username | username of the connecting client |
| Password | password of the connecting client |
| Remote | the remote address or ip of the client |
| Allow | true (allow this user) or false (deny this user) | 

ACL rules have 3 optional criteria and an filter match:
| Criteria | Usage | 
| -- | -- |
| Client | client id of the connecting client |
| Username | username of the connecting client |
| Remote | the remote address or ip of the client |
| Filters | an array of filters to match |

Rules are processed in index order (0,1,2,3), returning on the first matching rule. See [hooks/auth/ledger.go](hooks/auth/ledger.go) to review the structs.

Entries in the `Users` map take precedence over global authentication rules. A disabled user
is always denied, and a user with a configured password must supply that exact password;
neither case can fall back to a global allow rule. Enabled users without a password can
define ACLs only and defer authentication to the global rules.

The library ledger allows topic access when no ACL rule matches. To require explicit
grants, end the ACL list with `{Filters: auth.Filters{"#": auth.Deny}}` as a separate rule
after the grants. The cluster command adds this final deny automatically for auth files.

```go
server := mqtt.New(nil)
err := server.AddHook(new(auth.Hook), &auth.Options{
    Ledger: &auth.Ledger{
    Auth: auth.AuthRules{ // Auth disallows all by default
      {Username: "peach", Password: "password1", Allow: true},
      {Username: "melon", Password: "password2", Allow: true},
      {Remote: "127.0.0.1:*", Allow: true},
      {Remote: "localhost:*", Allow: true},
    },
    ACL: auth.ACLRules{ // ACL allows all by default
      {Remote: "127.0.0.1:*"}, // local superuser allow all
      {
        // user melon can read and write to their own topic
        Username: "melon", Filters: auth.Filters{
          "melon/#":   auth.ReadWrite,
          "updates/#": auth.WriteOnly, // can write to updates, but can't read updates from others
        },
      },
      {
        // Deny topics that were not explicitly granted above.
        Filters: auth.Filters{
          "#": auth.Deny,
        },
      },
    },
  }
})
```

The ledger can also be stored as JSON or YAML and loaded using the Data field:
```go
err := server.AddHook(new(auth.Hook), &auth.Options{
    Data: data, // build ledger from byte slice: yaml or json
})
```
See [examples/auth/encoded/main.go](examples/auth/encoded/main.go) for more information.

### Persistent Storage 
#### Redis
A basic Redis storage hook is available which provides persistence for the broker. It can be added to the server in the same fashion as any other hook, with several options. It uses github.com/go-redis/redis/v8 under the hook, and is completely configurable through the Options value. 
```go
err := server.AddHook(new(redis.Hook), &redis.Options{
  Options: &rv8.Options{
    Addr:     "localhost:6379", // default redis address
    Password: "",               // your password
    DB:       0,                // your redis db
  },
})
if err != nil {
  log.Fatal(err)
}
```
For more information on how the redis hook works, or how to use it, see the [examples/persistence/redis/main.go](examples/persistence/redis/main.go) or [hooks/storage/redis](hooks/storage/redis) code.

#### Pebble DB
There's also a Pebble Db storage hook if you prefer file-based storage. It can be added and configured in much the same way as the other hooks (with somewhat less options).
```go
err := server.AddHook(new(pebble.Hook), &pebble.Options{
  Path: pebblePath,
  Mode: pebble.NoSync,
})
if err != nil {
  log.Fatal(err)
}
```
For more information on how the pebble hook works, or how to use it, see the [examples/persistence/pebble/main.go](examples/persistence/pebble/main.go) or [hooks/storage/pebble](hooks/storage/pebble) code.

#### Badger DB
Similarly, for file-based storage, there is also a BadgerDB storage hook available. It can be added and configured in much the same way as the other hooks.
```go
err := server.AddHook(new(badger.Hook), &badger.Options{
  Path: badgerPath,
})
if err != nil {
  log.Fatal(err)
}
```
For more information on how the badger hook works, or how to use it, see the [examples/persistence/badger/main.go](examples/persistence/badger/main.go) or [hooks/storage/badger](hooks/storage/badger) code.

There is also a BoltDB hook which has been deprecated in favour of Badger, but if you need it, check [examples/persistence/bolt/main.go](examples/persistence/bolt/main.go).

### Clustering (experimental)

The following example covers a single tenant. For shared clusters use the [multi-tenancy guide](cluster/MULTITENANCY.md).

The cluster hook joins multiple servers into one logical broker. A message published on any node reaches matching subscribers on every node, and a client can reconnect to any node and resume its session. Nodes find each other and detect failures using gossip ([hashicorp/memberlist](https://github.com/hashicorp/memberlist)). Each node announces the topic filters its clients subscribe to, and forwards each publish once to every other node with matching subscribers. A session registry, replicated with [hashicorp/raft](https://github.com/hashicorp/raft), records which node owns each client id.
```go
node, err := cluster.New(server, cluster.Options{
  NodeName:    "n1",                       // must be unique in the cluster
  BindPort:    7946,                       // gossip port
  ForwardAddr: ":7947",                    // peer links between nodes
  RaftAddr:    ":7948",                    // session registry
  Seeds:       []string{"10.0.0.2:7946"}, // any existing nodes; empty only for the very first node
})
if err != nil {
  log.Fatal(err)
}

err = server.AddHook(node, nil)
if err != nil {
  log.Fatal(err)
}

err = node.Start()
if err != nil {
  log.Fatal(err)
}
```
Closing the server leaves the cluster.

| Behaviour | Guarantee |
|---|---|
| Sessions | Strongly consistent. When a client connects, its node claims the client id in the registry and takes the session (subscriptions and inflight messages) over from the previous node. A client is never connected to two nodes at once. |
| Quorum loss | A node that loses contact with a majority of nodes for `LeaseTimeout` (default 10s) disconnects its clients, and refuses new connections until contact is restored. Packets from its clients are refused as soon as the lease expires, so a node resuming from a pause can't serve stale sessions. Sessions favour consistency over availability. |
| Unreachable previous node | If the node that held a session can't be reached, the new node waits a little longer than `LeaseTimeout`, by which time the old node has closed the connection, then confirms through the registry that nothing has claimed the session since, before admitting the client. That session's state is lost. |
| Routes (which nodes have subscribers) | Eventually consistent. A message published just after a client subscribes on another node may not reach that client. |
| Forwarding between nodes | When a peer can't keep up, QoS 0 messages are dropped, and QoS 1 and 2 messages wait for room, slowing their publishers down. Messages are lost if a node fails mid-forward. QoS applies to each hop: publisher to node, and node to subscriber. |
| Shared subscriptions | Each message reaches one group member across the cluster. A local member is preferred; otherwise a random node with a member is chosen. |
| Will messages | Forwarded like any other publish. A delayed will is cancelled if the session resumes on any node. |
| `$SYS` topics | Per node, never forwarded. |
| Retained messages | Replicated to every node, and kept when the node they were published on leaves. Each change is versioned by the time and node it was published on, and the latest wins, so concurrent changes converge (node clocks should be synchronised). A node joining or reconnecting receives a snapshot of all retained messages. |

Deleted retained messages are remembered for `RetainedTombstoneTTL` (default 24h), so a node which missed a deletion can't restore the message; a node rejoining after longer than that may. Storage hooks only persist retained messages published to their own node; others are recovered from the other nodes when a node rejoins.

The registry defaults to memory. Replacing a majority of voters at once can lose ownership records. Configure `RaftLogStore`, `RaftStableStore` and `RaftSnapshotStore` for persistence. Only the first node of a new cluster should start without `Seeds`, as a node without seeds creates a new cluster. Keep peer ports private and follow the [shared broker guide](cluster/MULTITENANCY.md) for peer encryption and recovery.

#### Operating a cluster
- **Draining:** `node.Drain(ctx, cluster.DrainOptions{Rate: 100})` prepares a node for maintenance. It refuses new connections (reason code `0x9C`, use another server), hands over registry leadership, and disconnects its clients so they reconnect to other nodes, at `Rate` clients per second. Their wills are not sent, as they haven't failed. Persistent sessions left offline are then moved to other nodes. Stop the server once it returns. The example drains on `SIGTERM`, or on `POST /drain`.
- **Metrics:** `node.Stats()` returns counters and state (forwarding, routes, retained replication, session claims and takeovers, fencing, draining, registry and per-peer link health), and `node.MetricsHandler()` serves them in the Prometheus text format, without adding a dependency.
- **First node:** set `Bootstrap: true` on the first node, along with the other nodes as `Seeds`. It creates the cluster if no seed is reachable, and joins it otherwise, so it can be restarted with the same configuration.

#### Testing under faults
[cluster/chaos](cluster/chaos) runs a five node cluster in docker and injects real network faults while clients move sessions between nodes. The faults are partitions with `iptables` (one node, a 2/3 split, the leader, and a non-transitive bridge), delay and packet loss with `tc netem`, killing the leader, pausing a node beyond its lease, and a rolling drain and restart of every node. After each fault heals, it checks that:
- no client was ever served by two nodes at once,
- messages from every node reach every node exactly once,
- retained messages converge, and
- every session is held by exactly one node.
```bash
cd cluster/chaos && go test -tags chaos -v -timeout 30m
```

#### Benchmarks
Run the [local comparison](examples/benchmark/cluster-bench.sh) from the repository root.
It uses [loadtest](examples/benchmark/loadtest) to compare standalone, single-node and
three-node brokers. Set `MQTT_STRESSER` to the path of an installed `mqtt-stresser`
binary to include its workload.

```sh
./examples/benchmark/cluster-bench.sh
go test ./cluster -run '^$' -bench . -benchmem
```

For cross-tenant delivery and latency under load, see the [tenant tests](hooks/tenant/README.md#tests).

See [examples/cluster/main.go](examples/cluster/main.go) to run a cluster locally, or the [cluster](cluster) package docs for all options.

## Developing with Event Hooks
Many hooks are available for interacting with the broker and client lifecycle. 
The function signatures for all the hooks and `mqtt.Hook` interface can be found in [hooks.go](hooks.go).

> The most flexible event hooks are OnPacketRead, OnPacketEncode, and OnPacketSent - these hooks be used to control and modify all incoming and outgoing packets.

| Function               | Usage                                                                                                                                                                                                                                                                                                      | 
|------------------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| OnStarted              | Called when the server has successfully started.                                                                                                                                                                                                                                                           |
| OnStopped              | Called when the server has successfully stopped.                                                                                                                                                                                                                                                           | 
| OnConnectAuthenticate  | Called when a user attempts to authenticate with the server. An implementation of this method MUST be used to allow or deny access to the server (see hooks/auth/allow_all or basic). It can be used in custom hooks to check connecting users against an existing user database. Returns true if allowed. |
| OnACLCheck             | Called when a user attempts to publish or subscribe to a topic filter. As above.                                                                                                                                                                                                                           |
| OnSysInfoTick          | Called when the $SYS topic values are published out.                                                                                                                                                                                                                                                       |
| OnConnect              | Called when a new client connects, may return an error or packet code to halt the client connection process.                                                                                                                                                                                               | 
| OnSessionEstablish     | Called immediately after a new client connects and authenticates and immediately before the session is established and CONNACK is sent.                                                                                                                                                                    |
| OnSessionEstablished   | Called when a new client successfully establishes a session (after OnConnect)                                                                                                                                                                                                                              | 
| OnDisconnect           | Called when a client is disconnected for any reason.                                                                                                                                                                                                                                                       | 
| OnAuthPacket           | Called when an auth packet is received. It is intended to allow developers to create their own mqtt v5 Auth Packet handling mechanisms. Allows packet modification.                                                                                                                                        | 
| OnPacketRead           | Called when a packet is received from a client. Allows packet modification.                                                                                                                                                                                                                                | 
| OnPacketEncode         | Called immediately before a packet is encoded to be sent to a client. Allows packet modification.                                                                                                                                                                                                          | 
| OnPacketSent           | Called when a packet has been sent to a client.                                                                                                                                                                                                                                                            | 
| OnPacketProcessed      | Called when a packet has been received and successfully handled by the broker.                                                                                                                                                                                                                             | 
| OnSubscribe            | Called when a client subscribes to one or more filters. Allows packet modification.                                                                                                                                                                                                                        | 
| OnSubscribed           | Called when a client successfully subscribes to one or more filters.                                                                                                                                                                                                                                       | 
| OnSelectSubscribers    | Called when subscribers have been collected for a topic, but before shared subscription subscribers have been selected. Allows receipient modification.                                                                                                                                                    | 
| OnUnsubscribe          | Called when a client unsubscribes from one or more filters. Allows packet modification.                                                                                                                                                                                                                    | 
| OnUnsubscribed         | Called when a client successfully unsubscribes from one or more filters.                                                                                                                                                                                                                                   | 
| OnPublish              | Called when a client publishes a message. Allows packet modification.                                                                                                                                                                                                                                      | 
| OnPublished            | Called when a client has published a message to subscribers.                                                                                                                                                                                                                                               | 
| OnPublishDropped       | Called when a message to a client is dropped before delivery, such as if the client is taking too long to respond.                                                                                                                                                                                         | 
| OnRetainMessage        | Called then a published message is retained.                                                                                                                                                                                                                                                               | 
| OnRetainPublished      | Called then a retained message is published to a client.                                                                                                                                                                                                                                                   | 
| OnQosPublish           | Called when a publish packet with Qos >= 1 is issued to a subscriber.                                                                                                                                                                                                                                      | 
| OnQosComplete          | Called when the Qos flow for a message has been completed.                                                                                                                                                                                                                                                 | 
| OnQosDropped           | Called when an inflight message expires before completion.                                                                                                                                                                                                                                                 | 
| OnPacketIDExhausted    | Called when a client runs out of unused packet ids to assign.                                                                                                                                                                                                                                              | 
| OnWill                 | Called when a client disconnects and intends to issue a will message. Allows packet modification.                                                                                                                                                                                                          | 
| OnWillSent             | Called when an LWT message has been issued from a disconnecting client.                                                                                                                                                                                                                                    | 
| OnClientExpired        | Called when a client session has expired and should be deleted.                                                                                                                                                                                                                                            | 
| OnRetainedExpired      | Called when a retained message has expired and should be deleted.                                                                                                                                                                                                                                          | 
| StoredClients          | Returns clients, eg. from a persistent store.                                                                                                                                                                                                                                                              | 
| StoredSubscriptions    | Returns client subscriptions, eg. from a persistent store.                                                                                                                                                                                                                                                 | 
| StoredInflightMessages | Returns inflight messages, eg. from a persistent store.                                                                                                                                                                                                                                                    | 
| StoredRetainedMessages | Returns retained messages, eg. from a persistent store.                                                                                                                                                                                                                                                    | 
| StoredSysInfo          | Returns stored system info values, eg. from a persistent store.                                                                                                                                                                                                                                            | 

If you are building a persistent storage hook, see the existing persistent hooks for inspiration and patterns. If you are building an auth hook, you will need `OnACLCheck` and `OnConnectAuthenticate`.

### Inline Client (v2.4.0+)
It's now possible to subscribe and publish to topics directly from the embedding code, by using the `inline client` feature. Currently, the inline client does not support shared subscriptions. The Inline Client is an embedded client which operates as part of the server, and can be enabled in the server options:
```go
server := mqtt.New(&mqtt.Options{
  InlineClient: true,
})
```
Once enabled, you will be able to use the `server.Publish`, `server.Subscribe`, and `server.Unsubscribe` methods to issue and received messages from broker-adjacent code.

> See [direct examples](examples/direct/main.go) for real-life usage examples.

#### Inline Publish
To publish basic message to a topic from within the embedding application, you can use the `server.Publish(topic string, payload []byte, retain bool, qos byte) error` method.

```go
err := server.Publish("direct/publish", []byte("packet scheduled message"), false, 0)
```
> The Qos byte in this case is only used to set the upper qos limit available for subscribers, as per MQTT v5 spec.

#### Inline Subscribe
To subscribe to a topic filter from within the embedding application, you can use the `server.Subscribe(filter string, subscriptionId int, handler InlineSubFn) error` method with a callback function. Note that only QoS 0 is supported for inline subscriptions. If you wish to have multiple callbacks for the same filter, you can use the MQTTv5 `subscriptionId` property to differentiate.

```go
callbackFn := func(cl *mqtt.Client, sub packets.Subscription, pk packets.Packet) {
    server.Log.Info("inline client received message from subscription", "client", cl.ID, "subscriptionId", sub.Identifier, "topic", pk.TopicName, "payload", string(pk.Payload))
}
server.Subscribe("direct/#", 1, callbackFn)
```

#### Inline Unsubscribe
You may wish to unsubscribe if you have subscribed to a filter using the inline client. You can do this easily with the `server.Unsubscribe(filter string, subscriptionId int) error` method:

```go
server.Unsubscribe("direct/#", 1)
```

### Packet Injection
If you want more control, or want to set specific MQTT v5 properties and other values you can create your own publish packets from a client of your choice. This method allows you to inject MQTT packets (no just publish) directly into the runtime as though they had been received by a specific client. 

Packet injection can be used for any MQTT packet, including ping requests, subscriptions, etc. And because the Clients structs and methods are now exported, you can even inject packets on behalf of a connected client (if you have a very custom requirements).

Most of the time you'll want to use the Inline Client described above, as it has unique privileges: it bypasses all ACL and topic validation checks, meaning it can even publish to $SYS topics. In this case, you can create an inline client from scratch which will behave the same as the built-in inline client.

```go
cl := server.NewClient(nil, "local", "inline", true)
server.InjectPacket(cl, packets.Packet{
  FixedHeader: packets.FixedHeader{
    Type: packets.Publish,
  },
  TopicName: "direct/publish",
  Payload: []byte("scheduled message"),
})
```

> MQTT packets still need to be correctly formed, so refer our [the test packets catalogue](packets/tpackets.go) and [MQTTv5 Specification](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) for inspiration.

See the [hooks example](examples/hooks/main.go) to see this feature in action.


### Testing
#### Unit Tests
Mochi MQTT tests over a thousand scenarios with thoughtfully hand written unit tests to ensure each function does exactly what we expect. You can run the tests using go:
```
go run --cover ./...
```

#### Paho Interoperability Test
You can check the broker against the [Paho Interoperability Test](https://github.com/eclipse/paho.mqtt.testing/tree/master/interoperability) by starting the broker using `examples/paho/main.go`, and then running the mqtt v5 and v3 tests with `python3 client_test5.py` from the _interoperability_ folder. 

> Note that there are currently a number of outstanding issues regarding false negatives in the paho suite, and as such, certain compatibility modes are enabled in the `paho/main.go` example.


## Contribution Guidelines
Contributions and feedback are both welcomed and encouraged! [Open an issue](https://github.com/upperz-llc/mqtt/issues) to report a bug, ask a question, or make a feature request. If you open a pull request, please try to follow the following guidelines:
- Try to maintain test coverage where reasonably possible.
- Clearly state what the PR does and why.
- Please remember to add your SPDX FileContributor tag to files where you have made a meaningful contribution.

[SPDX Annotations](https://spdx.dev) are used to clearly indicate the license, copyright, and contributions of each file in a machine-readable format. If you are adding a new file to the repository, please ensure it has the following SPDX header:
```go
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2023 mochi-mqtt
// SPDX-FileContributor: Your name or alias <optional@email.address>

package name
```

Please ensure to add a new `SPDX-FileContributor` line for each contributor to the file. Refer to other files for examples. Please remember to do this, your contributions to this project are valuable and appreciated - it's important to receive credit! 

## Stargazers over time 🥰
[![Stargazers over time](https://starchart.cc/upperz-llc/mqtt.svg)](https://starchart.cc/upperz-llc/mqtt)
Are you using Mochi MQTT in a project? [Let us know!](https://github.com/upperz-llc/mqtt/issues)

