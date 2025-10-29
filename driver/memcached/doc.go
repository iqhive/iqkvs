// Package memcached is a memcached-backed store, in four protocols behind one
// seam.
//
// It is the second remote driver in this repository and the first whose backend
// is a cache and nothing else. That changes what honesty costs. memcached
// writes nothing to a disk, discards the least recently used item whenever it
// wants the memory, has no enumeration, no change feed and no transaction, and
// shares every server with whatever else is using it. A driver over it is worth
// having precisely because it says all of that in a descriptor a caller can
// act on rather than discovering it one incident at a time.
//
// Four wire implementations ship and none is deprecated by this project:
// an adapter over the maintained client, github.com/bradfitz/gomemcache, and a
// classic text client, a binary client and a meta client written here.
// [Config.Protocol] selects one. They are not interchangeable, and that is the
// point of criterion 35: only the meta protocol can ask whether a key
// exists without fetching it, and two of the four have both halves of a
// compare-and-swap while two do not, so the descriptor a store publishes is not
// the same for all four. [Store] is an interface for that reason, and a caller
// asks what they got with a type assertion or through [iqkvs.FeaturesOf].
//
// # Backend version window
//
// memcached 1.6 and later, which is what section 32 names and what the meta
// commands need. The floor is the meta protocol's arrival rather than any
// command the classic clients issue, and it binds every variant rather than
// only the meta one, because two portable operations need an expiry read and
// nothing but a meta get returns one. Every memcached storage command carries
// an expiry that replaces whatever the item had, so
// [iqkvs.WriteOptions.PreserveTTL] has to read the item's own first, and
// [iqkvs.ExpirationReader.Expiration] is that read. MAPPING.md says why the one
// is on every variant and the existence check is not.
//
// An older server is refused for the meta protocol and described rather than
// refused for the other three. A store on the adapter, the text or the binary
// protocol opens against a server without the meta commands, because the
// classic protocol is every memcached's, and it then publishes the TTL, the
// conditional and the counter capabilities as unknown with
// Limits.ConfigDependent set, carries a note naming the calls that fail, and is
// refused by a strict [iqkvs.Require]. Those calls answer with
// [iqkvs.ErrUnsupported], which is the branch a caller writes for an operation
// a backend cannot perform.
//
// The counter is in that list because part of it is an expiry read rather than
// arithmetic. Creating a counter and adding to one are single commands that
// carry their own expiry or leave the item's alone, and both work against such
// a server; a decrement and a value the server will not add to are a read and a
// write back, and a write back has to carry the expiry it must not change. So
// those fail rather than rewriting the item with no expiry at all, which would
// turn a counter the caller gave an hour into one that never goes away.
//
// Deployments: one server, or several that do not know about each other. There
// is no cluster here and nothing to discover; which server holds a key is the
// client's decision alone, which is why two clients that hash keys differently
// see two different caches. The three clients written here use ketama
// consistent hashing; the maintained client does not, and MAPPING.md says what
// that means for a caller changing Config.Protocol against a live deployment.
//
// What has been run against what is in MAPPING.md. Nothing in this package has
// been run against a memcached server: everything here is decided against an
// in-process server written for these tests, which speaks all three protocols
// over a socket and is not a deployment.
//
// # Unsupported capabilities
//
// There is no enumeration, no watch, no transaction, no snapshot, no image and
// no flush to durability, because memcached has no command for any of them and
// no honest way to compose one. There is no Swap, because nothing returns a
// previous value and writes a new one in the same command. There is no atomic
// batch: there is no multi-key write at all. There is no Clear, which is this
// driver's own decision rather than a gap in the backend: the portable Clear
// removes what a store is responsible for, and this store's scope is servers it
// shares with every other program using them, so the only clear it could
// perform would remove keys it never wrote. [Store.FlushAll] is that command
// under the name of the command it issues, and Config.AllowFlush has to permit
// it.
//
// Two more are refused per protocol rather than for the driver. Existence
// without a fetch is the meta protocol's alone, because section 16 forbids
// answering it with a read whose value is thrown away and no other protocol
// here has a command for it. A version and a compare-and-swap need both a
// conditional write and a conditional delete, and the classic text protocol and
// the maintained client have the first without the second, so those two
// variants claim neither. Each refusal and its reason is a row in MAPPING.md,
// which a test holds to the running store.
//
// # Backend configuration the descriptor depends on
//
// Two things in the descriptor are the server's rather than this driver's, and
// section 4 names both. The item size limit, which an operator sets with -I,
// decides the largest value this store accepts and therefore the largest reply
// its parsers will read. And whether the server has the meta protocol decides
// whether the protocol a caller asked for exists on it: a server that does not
// have it fails [Open] with an error naming the protocol rather than opening a
// store with fewer capabilities than the caller's code was written against.
//
// The probe reads both at Open, inside the one bounded check the constructor is
// allowed, and both are read-only. A store that did not probe publishes the
// item size limit as a default with Limits.ConfigDependent set, and publishes
// as unknown every capability that would have depended on the answer nobody
// asked for: the TTL and conditional families and the counter on the three
// classic protocols, and everything on the meta protocol, whose every command
// is one of the ones in question. A strict [iqkvs.Require] refuses such a store, which is section
// 4's rule and the reason a caller can act on this value at all. It leaves
// the protocol question itself open rather than refusing to open.
//
// # A server with no memory
//
// A server that has no memory for a write refuses it before storing anything,
// over every protocol, and the error is [iqkvs.KindCapacity], not ambiguous and
// to be retried after a pause ([iqkvs.IsRetryable]): a server started with -M
// refuses while it is full and takes the same write once items have been
// deleted or have expired, and any server refuses for a moment when its
// eviction cannot free a slot. A value too large for the server is refused
// before it is stored too, and is internal and never to be retried, because
// waiting does not make it smaller.
//
// The two can look alike over the binary protocol. A server has answered a
// value just over what it holds, inside the item size limit this driver
// publishes, with the status for no memory rather than the one for a value too
// large, and that refusal is retried like any other: it clears when the value
// is written smaller or the server is given more memory, and not by waiting.
// The text and meta protocols name the same value as too large. Through the
// adapter the maintained client reports the server's reply as a line it did not
// expect, which is classified as unknown.
//
// # The native escape hatch
//
// [Store.Client] and [Store.Unwrap] both return the client this store issues
// its commands through, and [AdapterClient] returns it with its type for the
// one variant whose client is somebody else's. The type is the protocol's,
// which is why the interface declares any: a store on the adapter hands back a
// *memcache.Client and the three written here hand back this package's own. A
// caller who closes it has closed this store's connections.
//
// # Beyond the portable interface
//
// [Store.FlushAll] empties every server, is refused unless Config.AllowFlush
// permits it, and is the only thing here that removes a key nobody named.
// [Store.OpenConnections] reports how many connections this store holds,
// counted where this driver dials, which is what section 10 asks of a remote
// driver and no Store surface can answer, and [Store.OperationDials] reports
// how many it has opened for its callers' operations altogether, which is the
// figure that shows a pool opening a socket for the work rather than for the
// callers sharing it. [Store.ProbeReport] says what the
// probe at Open learnt and what it could not, and [Store.Reprobe] asks the
// servers again without changing the descriptor. [Store.Protocol] says which of
// the four this store is speaking.
//
// # Connection strings
//
// The scheme carries whether the transport is secured, and there is no path,
// because memcached has no database to select:
//
//	memcached://localhost:11211
//	memcached://h1:11211,h2:11211?protocol=meta&timeout=100ms
//	memcacheds://cache.example:11211?keys=base64url
//
// Nothing in the query string can turn transport security off. The fields that
// would are fields of [Config.TLS], whose type is named here as [TLS] so that a
// caller outside this repository can write the whole configuration in one
// literal, and they are set in Go where a reviewer sees them.
//
// dsngen:grammar begin (generated from the Config tags; edit those, not this)
//
//	memcached|memcacheds://[user[:password]@]host[,host...][?allowflush=&dialtimeout=&disablehealthcheck=&healthtimeout=&idleconns=&keepalive=&keys=&maxperrequest=&maxvalue=&name=&probe=&protocol=&requesttimeout=]
//
//	allowflush          true|false                     — AllowFlush permits [Store.FlushAll], which empties every server this store is connected to, including the keys of every other program sharing them
//	dialtimeout         duration, such as 100ms or 5s  — DialTimeout bounds establishing one connection
//	disablehealthcheck  true|false                     — DisableHealthCheck opens without reaching a server at all, for a program that must start when its cache is down and has its own way of coping
//	healthtimeout       duration, such as 100ms or 5s  — HealthTimeout bounds the one check Open performs, which is the ping and the probe together
//	idleconns           integer                        — MaxIdleConns is how many idle connections this driver keeps per server
//	keepalive           duration, such as 100ms or 5s  — KeepAlive is how often an idle connection is probed by the operating system, which is what detects a connection the other end has silently stopped answering on
//	keys                base64url|sha256               — KeyEncoding transforms keys so that a caller whose keys are not legal memcached keys can use this store
//	maxperrequest       integer                        — MaxKeysPerRequest is how many keys one batch carries before it is split into several
//	maxvalue            size, such as 64KiB or 2MB     — MaxValueBytes is the item size limit this store publishes and validates against before the probe reads the server's own
//	name                string                         — Name identifies this store in its descriptor, for telling two apart
//	probe               true|false                     — ProbeServer decides whether Open asks the server about its own configuration
//	protocol            meta|text|binary|adapter       — Protocol selects the wire implementation
//	requesttimeout      duration, such as 100ms or 5s  — Timeout bounds one request and its reply, and is the deadline a call whose context carries none is given
//
// dsngen:grammar end
package memcached
