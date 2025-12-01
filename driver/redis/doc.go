// Package redis is a Redis-backed store built on the rueidis client.
//
// It is the first driver in this repository whose backend is on the other side
// of a socket. That changes what a driver is for. Everything above it acts on
// what the descriptor says, and the descriptor describes a server this code
// does not own, cannot fix and did not configure, so the driver's first job is
// to be honest about that server rather than to be complete about it. A
// capability that depends on how somebody else configured the server is either
// read at Open by the probe or published as unknown, and a strict requirement
// refuses a store whose capability is unknown.
//
// Shared Redis formats let a caller change client libraries without migrating
// stored values, expiries or counters. Client-specific behavior must not change
// those formats or their conformance obligations.
//
// # What this driver is not
//
// It is not a Redis client. It maps one portable key-value model onto the
// string commands and nothing else: no lists, no sets, no sorted sets, no
// streams, no scripting. Everything that is not that model is reached through
// [Store.Client], which hands back the rueidis client itself.
//
// # Backend version window
//
// Redis 7.0 and later, and Valkey 8 and later. The floor is where the commands
// this driver issues all exist: GETEX arrived in 6.2, SET with GET in 6.2, and
// UNLINK in 4.0, so 7.0 is comfortably above the oldest server that would work
// and is the oldest the project tests. A server older than that answers "ERR
// unknown command" for one of them, which this driver reports as an
// unsupported operation rather than as a failure of the store.
//
// Deployments: one server, a cluster and a sentinel set. The cluster and the
// sentinel set parse and open; what the project has tested against a live
// backend is recorded in MAPPING.md, and the sentinel set is untested because
// no environment in this phase runs one.
//
// # Unsupported capabilities
//
// There are no versions and no compare-and-swap, because which of the five
// strategies Redis affords is used is criterion 34 and a version token
// published before that decision would change under the callers who stored it.
// There is no transaction: Redis has MULTI and EXEC, they have neither rollback
// nor the isolation this library's Txn declares, and section 16 says to reach
// scripting through the escape hatch rather than to approximate one. There is
// no watch yet, no snapshot, no image, no ordered or consistent enumeration,
// and no exact count or size.
//
// There is no Clear either, which is this driver's own decision rather than a
// gap in the backend. The portable Clear removes what a store is responsible
// for, and this store's scope is a logical database it shares with whatever
// else the operator put in it, so the only clear it could perform would remove
// keys it never wrote. What it has instead is [Store.DeletePrefix], which
// removes a scope that exists and is what a namespaced store clears itself by,
// and [Store.FlushDB], which empties the database under the name of the command
// it issues and is refused unless Config.AllowFlush permits it. Each refusal
// and its reason is a row in MAPPING.md, which a test holds to the running
// store, so that list cannot quietly fall behind this one.
//
// # Backend configuration the descriptor depends on
//
// Four things in the descriptor are the server's rather than this driver's.
// The persistence settings, appendonly, appendfsync and save, decide the
// durability and whether the store is persistent at all. The eviction policy,
// maxmemory-policy, decides whether values disappear on their own, which is why
// retention is published as backend-configured rather than as a fact: an
// operator can change the policy with one command while a store runs.
// notify-keyspace-events decides whether a watch is possible at all, which the
// checkpoint that adds one will act on. And proto-max-bulk-len decides the
// largest value the server will accept, which is the published value limit and
// the published key limit when it is the smaller of the two.
//
// The probe reads all four at Open, inside the one bounded check the
// constructor is allowed, and it is read-only. A server whose access control
// list refuses CONFIG leaves the fields it would have decided unknown and marks
// the published limits as depending on a configuration nobody read, which is a
// correctly locked-down deployment rather than a failure: the store opens and
// works, and what it may not do is claim what it could not read. A store whose
// probe answered publishes the limits the server reported, and
// Limits.ConfigDependent is then false because nothing was left to a default.
//
// # The native escape hatch
//
// [Store.Client] and [Store.Unwrap] both return the rueidis client this store
// issues its commands through. It is how a caller reaches a Redis data type
// this driver does not map, a Lua script, or a command added after this was
// written. A caller who closes it has closed this store's connection, and a
// caller who writes a value through it that this store then reads is subject to
// the same rules as any other client of the same server.
//
// # Beyond the portable interface
//
// Four methods on [Store] are this driver's own rather than the portable
// model's. [Store.FlushDB] empties the database in one command, is refused
// unless Config.AllowFlush permits it, and is the only thing here that removes
// a key nobody named. [Store.OpenConnections] reports how many connections this
// store's client holds, counted at the dial function it gave the client
// library, which is what section 10 asks of a remote driver and no Store
// surface can answer.
// [Store.ProbeReport] says what the probe at Open learnt and what it could not,
// which is how an operator finds out why a capability is unknown, and
// [Store.Reprobe] asks the server again without changing the descriptor, which
// is how they find out that the server's configuration has changed underneath a
// running store.
//
// # Connection strings
//
// The scheme carries the deployment shape, and the path is the logical database
// except under redis-sentinel, where it is the master set:
//
//	redis://localhost:6379/0
//	rediss://user:password@redis.example:6380/0
//	redis-cluster://a:6379,b:6379,c:6379
//	redis-sentinel://s1:26379,s2:26379/mymaster
//
// Nothing in the query string can turn transport security off. The parameters
// that would are fields of [Config], set in Go where a reviewer sees them.
//
// dsngen:grammar begin (generated from the Config tags; edit those, not this)
//
//	redis|rediss|redis-sentinel|rediss-sentinel|redis-cluster|rediss-cluster://[user[:password]@]host[,host...][?allowemptykey=&allowflush=&blockingdelete=&clientname=&clientsidecache=&connections=&dialtimeout=&disablehealthcheck=&healthtimeout=&keepalive=&maxperrequest=&name=&poolsize=&probe=&readfromreplicas=&scanbatch=&writetimeout=]
//
//	allowemptykey       true|false                     — AllowEmptyKey accepts the empty string as a key
//	allowflush          true|false                     — AllowFlush permits [Store.FlushDB], which empties the whole database in one command, including the keys of anything else sharing it
//	blockingdelete      true|false                     — BlockingDelete sends DEL rather than UNLINK for every removal this driver performs, which is criterion 37
//	clientname          string                         — ClientName is the name this connection reports to CLIENT LIST, so that an operator looking at the server can tell which process holds it
//	clientsidecache     duration, such as 100ms or 5s  — ClientSideCacheTTL turns on the client library's opt-in client-side cache for the single-key reads, Get and Append, bounding how long a value may be held locally
//	connections         integer                        — PipelineConnections is how many connections this client pipelines its commands over, per node
//	dialtimeout         duration, such as 100ms or 5s  — DialTimeout bounds establishing one connection
//	disablehealthcheck  true|false                     — DisableHealthCheck opens without reaching the server at all, for a program that must start when its backend is down and has its own way of coping
//	healthtimeout       duration, such as 100ms or 5s  — HealthTimeout bounds the one check Open performs, which is the ping and the probe together
//	keepalive           duration, such as 100ms or 5s  — KeepAlive is how often an idle connection is probed, which is what detects a connection the other end has silently stopped answering on
//	maxperrequest       integer                        — MaxKeysPerRequest is how many keys one request carries before a batch is split into several
//	name                string                         — Name identifies this store in its descriptor, for telling two apart
//	poolsize            integer                        — PoolSize is the number of connections reserved for the commands that cannot be pipelined, which here is the transaction an atomic batch with expiries needs
//	probe               true|false                     — ProbeServer decides whether Open asks the server about its own configuration
//	readfromreplicas    true|false                     — ReadFromReplicas sends read-only commands to replicas, which multiplies the read throughput and costs linearizability: a replica may not yet have the write a caller just made
//	scanbatch           integer                        — ScanBatchSize is the COUNT an enumeration asks each node for when the caller names no batch size
//	writetimeout        duration, such as 100ms or 5s  — WriteTimeout bounds how long a connection waits for the responses to the commands written to it
//
// dsngen:grammar end
package redis
