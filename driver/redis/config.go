package redis

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// The schemes this driver answers to.
//
// They are several rather than one because the deployment shape is part of the
// address: a connection string cannot say "these three hosts are a cluster" in
// its query parameters without a reader having to know which parameter does it,
// and the scheme is the part of a connection string people already read that
// way. Each shape has a plaintext scheme and one with transport security on,
// named as rediss is named for redis.
const (
	// Scheme is a plaintext connection to one server.
	Scheme = "redis"
	// SchemeTLS is the same with transport security on.
	SchemeTLS = "rediss"
	// SchemeSentinel addresses a sentinel set rather than a server. The master
	// set is the first path segment.
	SchemeSentinel = "redis-sentinel"
	// SchemeCluster addresses a cluster, whose nodes are discovered from the
	// addresses given.
	SchemeCluster = "redis-cluster"
	// SchemeSentinelTLS is SchemeSentinel with transport security on, for the
	// sentinels and for the servers they name alike, as rediss is redis with
	// it on.
	SchemeSentinelTLS = "rediss-sentinel"
	// SchemeClusterTLS is SchemeCluster with transport security on, for every
	// node of the cluster.
	SchemeClusterTLS = "rediss-cluster"
)

// The defaults, chosen so that a Config carrying only an address opens a store
// that is safe to leave running.
const (
	// DefaultScanBatchSize is the COUNT a scan asks each node for. Redis
	// treats COUNT as a hint about how much work one call may do rather than
	// as a page size, and a low value turns an enumeration into many round
	// trips while a high one can block the server for the whole of one.
	DefaultScanBatchSize = 256
	// DefaultMaxKeysPerRequest is how many keys one request carries before a
	// batch is split into several. Redis publishes no limit on the number of
	// arguments in a command, so this bounds the size of one request rather
	// than obeying a server rule, and it is why the published batch limit is
	// no limit at all.
	DefaultMaxKeysPerRequest = 1024
	// DefaultPort is appended to an address that names a host and no port.
	DefaultPort = "6379"
)

// TLS is the transport security configuration, under a name a caller can write.
//
// It is the same type every remote driver in this repository configures, so an
// operator who has set up one has set up all of them and a reviewer reads one
// thing. What the alias adds is the ability to name it: the shared type lives in
// an internal package, which a program outside this repository may not import,
// so without a name here a caller could set the field one line at a time and
// could never write it in the same composite literal as the rest of their
// configuration. The example in this package is written the way a caller would
// write it, which is how that was noticed here too.
//
// Verification is on in the zero value and there is one way to turn it off,
// named InsecureSkipVerify, which is a field of Go source rather than anything a
// connection string can reach.
type TLS = driverutil.TLS

// Config describes a Redis store.
//
// The zero value is not usable: a store needs an address, and there is no
// default address because a library that connected to localhost when nobody
// asked it to is a library that writes somebody's data into a development
// server.
//
//dsn:generate scheme=redis,rediss,redis-sentinel,rediss-sentinel,redis-cluster,rediss-cluster
type Config struct {
	// Addrs are the servers, as host:port. One address is a single server
	// unless Cluster is set; several are a cluster's seeds or a sentinel set.
	Addrs []string `dsn:"@host"`

	// Username is the ACL user. Empty uses the default user, which is what a
	// server without an access control list has.
	Username string `dsn:"@user"`

	// Password is the credential. It is never printed: [Config.String] renders
	// it as a marker and no error in this driver carries it.
	Password string `dsn:"@password,secret"`

	// DB is the logical database, taken from the connection string's path, so
	// that redis://localhost/3 selects database three. A cluster has only
	// database zero and rejects any other.
	DB int `dsn:"-"`

	// Cluster addresses the servers as a cluster rather than as one server. It
	// is set by the redis-cluster and rediss-cluster schemes and can be set
	// directly.
	Cluster bool `dsn:"-"`

	// SentinelMaster names the master set to ask the sentinels for. It is set
	// from the connection string's path under the redis-sentinel and
	// rediss-sentinel schemes.
	SentinelMaster string `dsn:"-"`

	// TLS is the transport security, shared with every other remote driver so
	// that an operator configures it once. The rediss, rediss-sentinel and
	// rediss-cluster schemes turn it on, for every connection the store makes; a
	// private certificate authority and a client certificate are set here,
	// because a connection string that could turn verification off would be a
	// connection string somebody pastes into a deployment to make an error go
	// away.
	TLS driverutil.TLS `dsn:"-"`

	// ClientName is the name this connection reports to CLIENT LIST, so that
	// an operator looking at the server can tell which process holds it.
	ClientName string `dsn:"clientname"`

	// Name identifies this store in its descriptor, for telling two apart.
	Name string `dsn:"name"`

	// DialTimeout bounds establishing one connection. Zero leaves the client
	// library's own default.
	DialTimeout time.Duration `dsn:"dialtimeout"`

	// WriteTimeout bounds how long a connection waits for the responses to the
	// commands written to it. Zero leaves the client library's own default,
	// which is derived from the keep-alive interval.
	WriteTimeout time.Duration `dsn:"writetimeout"`

	// KeepAlive is how often an idle connection is probed, which is what
	// detects a connection the other end has silently stopped answering on.
	// Zero leaves the client library's own default.
	//
	// It is also what the client library derives its background ping from, so
	// a short interval means a process holding many idle connections is
	// sending on all of them, and a long one means a dead connection is
	// noticed later.
	KeepAlive time.Duration `dsn:"keepalive"`

	// HealthTimeout bounds the one check Open performs, which is the ping and
	// the probe together. Zero selects [driverutil.DefaultHealthTimeout].
	HealthTimeout time.Duration `dsn:"healthtimeout"`

	// DisableHealthCheck opens without reaching the server at all, for a
	// program that must start when its backend is down and has its own way of
	// coping. It also disables the probe, so every server-dependent field is
	// reported as unknown.
	DisableHealthCheck bool `dsn:"disablehealthcheck"`

	// ProbeServer decides whether Open asks the server about its own
	// configuration. Unset probes when this driver built the connection and
	// does not when it borrowed one, which is section 4's default and is why
	// the field is a pointer: a plain bool cannot tell a caller who said
	// nothing from one who said no.
	ProbeServer *bool `dsn:"probe"`

	// AllowEmptyKey accepts the empty string as a key. Redis accepts it and
	// almost every empty key is a bug in the caller, so it is refused unless
	// somebody says otherwise in a line a reviewer can see.
	AllowEmptyKey bool `dsn:"allowemptykey"`

	// AllowFlush permits [Store.FlushDB], which empties the whole database in
	// one command, including the keys of anything else sharing it.
	//
	// It is the only way this driver removes a key it was not told the name of.
	// There is no Clear for the same reason: this store's scope is a database
	// it shares, so a clear of the scope is a flush of the database by another
	// route, and emptying somebody else's data is a decision that belongs in a
	// line a reviewer can see rather than in a method whose name sounds tidy.
	// The scoped removal is [Store.DeletePrefix], which needs no permission
	// because the caller says what to remove.
	AllowFlush bool `dsn:"allowflush"`

	// BlockingDelete sends DEL rather than UNLINK for every removal this
	// driver performs, which is criterion 37.
	//
	// The two commands remove the same key and differ in which thread frees
	// the value, and the server chooses that thread by the object's free
	// effort rather than by the bytes it holds. A string's free effort is one
	// however long the string is, and every value this driver writes is a
	// string, so both commands free in the thread that answered and a caller
	// storing values through this driver should expect no difference between
	// them at any size. Redis deletion measures the pair at the two sizes the
	// design names, and on the servers this repository pins there is no
	// difference for it to find.
	//
	// The difference UNLINK exists for needs a value whose free effort exceeds
	// the server's threshold, which means an aggregate that has grown past its
	// compact encoding; a deployment that puts one in this keyspace through the
	// escape hatch is the case where this setting begins to matter, and
	// TestIntegrationUnlinkDefersNoValueThisDriverWrites is what would fail if
	// a server changed the threshold under a value this driver does write. A
	// server with lazyfree-lazy-user-del turned on is the case where the
	// setting stops mattering altogether, because there DEL already behaves as
	// UNLINK does. The default is UNLINK because it is the command most Redis
	// advice names and because a keyspace that later holds an aggregate wants
	// the deferring one, rather than because it costs a caller here less.
	//
	// It is one line for the whole driver: DeleteMany, AtomicDeleteMany and the
	// unlink half of DeletePrefix all issue whichever command this selects. The
	// programs a compare-and-swap store runs are not affected, because a
	// program is cached by the text of its source and a text that varied with
	// this flag would be two programs rather than one.
	BlockingDelete bool `dsn:"blockingdelete"`

	// ReadFromReplicas sends read-only commands to replicas, which multiplies
	// the read throughput and costs linearizability: a replica may not yet
	// have the write a caller just made. The descriptor says so by reporting
	// eventual consistency.
	ReadFromReplicas bool `dsn:"readfromreplicas"`

	// ClientSideCacheTTL turns on the client library's opt-in client-side
	// cache for the single-key reads, Get and Append, bounding how long a
	// value may be held locally. Zero leaves it off. The server invalidates
	// entries as keys change, so the bound is a ceiling on staleness rather
	// than the staleness itself, and the descriptor reports eventual
	// consistency for as long as the window exists at all.
	//
	// It needs a server that speaks RESP3 and permits CLIENT TRACKING, which
	// is Redis 6 and later and Valkey, and which several proxies and every
	// emulator are not. Open fails against a server that refuses the command
	// rather than quietly running without a cache, because a caller who asked
	// for one and did not get it would be paying for a round trip they thought
	// they had avoided.
	ClientSideCacheTTL time.Duration `dsn:"clientsidecache"`

	// ScanBatchSize is the COUNT an enumeration asks each node for when the
	// caller names no batch size. Zero selects [DefaultScanBatchSize].
	ScanBatchSize int `dsn:"scanbatch"`

	// MaxKeysPerRequest is how many keys one request carries before a batch is
	// split into several. It is not a limit a caller can exceed: a larger
	// batch is split rather than refused, which is why the descriptor's batch
	// limit is zero. Zero selects [DefaultMaxKeysPerRequest].
	//
	// It does not apply to [Store.AtomicSetMany] or [Store.AtomicDeleteMany],
	// and cannot: splitting an indivisible batch would produce two batches
	// that are each indivisible and together are not. Those two send one
	// command whatever the batch's size, so a caller who hands them a hundred
	// thousand keys has written one command with a hundred thousand arguments,
	// which the server holds in memory while it parses it.
	MaxKeysPerRequest int `dsn:"maxperrequest"`

	// PipelineConnections is how many connections this client pipelines its
	// commands over, per node. It must be a power of two, because that is the
	// shape the client library's own setting takes. Zero leaves the library's
	// default, which is more than one so that a slow reply does not hold up
	// everything queued behind it.
	//
	// Lowering it costs throughput under concurrency and saves connections,
	// goroutines and the server's own per-client memory, which is what a
	// process holding many stores, or a server with many clients, runs out of
	// first.
	PipelineConnections int `dsn:"connections"`

	// PoolSize is the number of connections reserved for the commands that
	// cannot be pipelined, which here is the transaction an atomic batch with
	// expiries needs. Zero leaves the client library's own default.
	PoolSize int `dsn:"poolsize"`

	// CAS selects which of the five compare-and-swap strategies [OpenCAS]
	// builds, and is criterion 34. It is not a connection-string
	// parameter: the strategies change what is stored and which capabilities
	// survive, so choosing one belongs in Go where a reviewer sees it beside
	// the code that depends on it.
	CAS CASMode `dsn:"-"`

	// Versioning asks for a version token, which is what turns a
	// value-conditioned swap into a version-conditioned one. It changes the
	// representation, so it is opt-in, and the native mode refuses it because
	// the server keeps no version to report.
	Versioning bool `dsn:"-"`

	// Logger receives the lifecycle events: opening, what the probe found, and
	// closing. It never receives a key, a value or a credential.
	Logger *slog.Logger `dsn:"-"`
}

// String renders the effective configuration with its secrets redacted, which
// is what section 6 requires of a remote driver and what a program logs at
// startup.
//
// The redaction is by field rather than by searching the text, so a password
// that happened to look like a host name is still removed. What decides it is
// the same struct tag the connection-string parser is generated from.
func (c Config) String() string { return driverutil.Render(c) }

// GoString renders the same text for %#v.
//
// The verb prints a value as Go source and there is no Go source for this value
// that is safe to print, so what it prints is the rendering instead. It is kept
// beside [Config.Format] because a caller may hold this type behind a
// fmt.GoStringer and ask it directly, and because the two must not disagree
// about what a safe rendering is.
func (c Config) GoString() string { return driverutil.Render(c) }

// LogValue renders the same text for log/slog.
//
// A handler is given the value rather than a string: the text handler formats
// it with a verb, which String covers, and the JSON handler marshals it, which
// String does not. Resolving to text before either of them runs is what closes
// the second, and every handler resolves.
func (c Config) LogValue() slog.Value { return slog.StringValue(driverutil.Render(c)) }

// Format renders the same text under every verb a printer has.
//
// It is the method that decides this type. Package fmt consults a Stringer for
// %v, %s, %q, %x and %X and a GoStringer for %#v, and answers every other verb
// by reporting the value the verb did not suit, which restarts the walk with
// every method turned off and reaches the password field itself. A Formatter is
// consulted first and for every verb, so this is where the rule that a
// credential reaches no log is kept; [driverutil.FormatRedacted] says what each
// verb then prints.
func (c Config) Format(f fmt.State, verb rune) {
	driverutil.FormatRedacted(f, verb, driverutil.Render(c))
}

// MarshalJSON renders the same text for encoding/json.
//
// A program that dumps its whole configuration as JSON at startup reaches none
// of the printing methods, and what package encoding/json writes of a struct is
// its exported fields, the password among them. What is given up is a JSON
// round trip through this type, which nothing needs: a configuration is written
// down as a connection string, and [Config.ApplyDSN] is what reads one back
// with the credential in it.
func (c Config) MarshalJSON() ([]byte, error) { return driverutil.RedactedJSON(driverutil.Render(c)) }

// Validate reports a configuration that cannot be used, before anything is
// dialled.
//
// It is exported because a caller assembling a Config from its own settings
// deserves the error before the store is opened rather than a dial failure that
// says nothing about which field was wrong.
func (c Config) Validate() error {
	if len(c.Addrs) == 0 {
		return driverutil.InvalidConfig(driverName, "Addrs",
			"is empty; a Redis store has no default address, because connecting to localhost unasked writes somebody's data into a development server")
	}
	if slices.Contains(c.Addrs, "") {
		return driverutil.InvalidConfig(driverName, "Addrs", "contains an empty address")
	}

	switch {
	case c.Cluster && c.SentinelMaster != "":
		return driverutil.InvalidConfig(driverName, "Cluster",
			"is set beside SentinelMaster; a sentinel set and a cluster are two different deployments")
	case c.DB < 0:
		return driverutil.InvalidConfig(driverName, "DB", "is negative")
	case c.Cluster && c.DB != 0:
		return driverutil.InvalidConfig(driverName, "DB",
			"is not zero on a cluster, which has only database zero")
	case c.ReadFromReplicas && !c.Cluster:
		return driverutil.InvalidConfig(driverName, "ReadFromReplicas",
			"needs Cluster, because outside a cluster this driver has no way to learn where the replicas are")
	}

	switch {
	case c.DialTimeout < 0:
		return driverutil.InvalidConfig(driverName, "DialTimeout", "is negative")
	case c.WriteTimeout < 0:
		return driverutil.InvalidConfig(driverName, "WriteTimeout", "is negative")
	case c.KeepAlive < 0:
		return driverutil.InvalidConfig(driverName, "KeepAlive", "is negative")
	case c.HealthTimeout < 0:
		return driverutil.InvalidConfig(driverName, "HealthTimeout", "is negative")
	case c.ClientSideCacheTTL < 0:
		return driverutil.InvalidConfig(driverName, "ClientSideCacheTTL", "is negative")
	case c.ScanBatchSize < 0:
		return driverutil.InvalidConfig(driverName, "ScanBatchSize", "is negative")
	case c.MaxKeysPerRequest < 0:
		return driverutil.InvalidConfig(driverName, "MaxKeysPerRequest", "is negative")
	case c.PoolSize < 0:
		return driverutil.InvalidConfig(driverName, "PoolSize", "is negative")
	case c.PipelineConnections < 0:
		return driverutil.InvalidConfig(driverName, "PipelineConnections", "is negative")
	case c.PipelineConnections&(c.PipelineConnections-1) != 0:
		return driverutil.InvalidConfig(driverName, "PipelineConnections",
			"is not a power of two, which is the shape the client library's setting takes")
	}

	return c.TLS.Validate(driverName)
}

// normalise fills in the defaults. It is applied to a copy, so a caller's
// Config is never modified.
func (c Config) normalise() Config {
	if c.ScanBatchSize == 0 {
		c.ScanBatchSize = DefaultScanBatchSize
	}
	if c.MaxKeysPerRequest == 0 {
		c.MaxKeysPerRequest = DefaultMaxKeysPerRequest
	}
	addrs := make([]string, len(c.Addrs))
	for i, addr := range c.Addrs {
		addrs[i] = withDefaultPort(addr)
	}
	c.Addrs = addrs
	return c
}

// withDefaultPort appends the standard port to an address that names only a
// host.
//
// The client library refuses an address with no port, and a connection string
// that names a host and nothing else is the commonest thing anybody writes. An
// address in brackets is an IPv6 literal, whose own colons are not a port, so
// the port is looked for after the closing bracket rather than anywhere in the
// string.
func withDefaultPort(addr string) string {
	if addr == "" {
		return addr
	}
	if addr[0] == '[' {
		if end := strings.IndexByte(addr, ']'); end >= 0 && end == len(addr)-1 {
			return addr + ":" + DefaultPort
		}
		return addr
	}
	if strings.IndexByte(addr, ':') >= 0 {
		return addr
	}
	return addr + ":" + DefaultPort
}

// Option sets one field of a Config by name.
//
// The fields are the configuration and these are the named way to set them, so
// that a caller who builds a Config in Go writes the same thing a connection
// string says. An option never reads a field it does not set, so the order they
// are applied in cannot matter.
type Option func(*Config)

// WithAllowEmptyKey accepts the empty string as a key, and makes the descriptor
// claim it.
func WithAllowEmptyKey() Option { return func(c *Config) { c.AllowEmptyKey = true } }

// WithAllowFlush permits [Store.FlushDB].
func WithAllowFlush() Option { return func(c *Config) { c.AllowFlush = true } }

// WithBlockingDelete sends DEL rather than UNLINK for every removal, which is
// criterion 37's one line.
//
// A caller reaches for it when a deployment's rules name the command rather
// than the behaviour, which is an access rule that grants one of the two or an
// audit that reads the server's command statistics. For the values this driver
// stores the two do the same work, so it buys nothing back on its own;
// [Config.BlockingDelete] says why and says what would change that.
func WithBlockingDelete() Option { return func(c *Config) { c.BlockingDelete = true } }

// WithReadFromReplicas sends read-only commands to replicas, which the
// descriptor reports as eventual consistency.
func WithReadFromReplicas() Option { return func(c *Config) { c.ReadFromReplicas = true } }

// WithClientSideCache turns on the client library's opt-in cache for the
// single-key reads, bounding how long a value may be held locally.
//
// It makes the descriptor report eventual consistency, and it needs a server
// that speaks RESP3 and permits CLIENT TRACKING. [Config.ClientSideCacheTTL]
// says what both of those cost.
func WithClientSideCache(ttl time.Duration) Option {
	return func(c *Config) { c.ClientSideCacheTTL = ttl }
}

// WithProbe decides whether Open asks the server about its own configuration,
// overriding the default that follows from which constructor was used.
func WithProbe(probe bool) Option {
	return func(c *Config) { c.ProbeServer = &probe }
}

// WithLogger sends the lifecycle events somewhere. Nothing else in this driver
// writes anything anywhere.
func WithLogger(l *slog.Logger) Option { return func(c *Config) { c.Logger = l } }

// apply returns a copy of the configuration with the options applied.
func (c Config) apply(opts []Option) Config {
	for _, opt := range opts {
		if opt != nil {
			opt(&c)
		}
	}
	return c
}

// limits are the sizes this driver publishes before the probe runs.
//
// The value limit is Redis's documented default and the probe replaces it with
// what the server actually reports. ConfigDependent is left false here and set
// by the probe machinery for every field a diagnostic failed to read, so a
// store that read nothing publishes these as unverified and a strict
// requirement refuses it.
func (c Config) limits() iqkvs.Limits {
	return iqkvs.Limits{
		// A key is a bulk string, so the key limit and the value limit are the
		// same limit. Publishing the value limit for both would let a caller
		// build a key that no sane server accepts, so the key limit is the
		// documented practical one.
		MaxKeyBytes:   maxKeyBytes,
		MaxValueBytes: maxValueBytes,
		// Redis publishes no limit on the number of arguments a command
		// carries, and this driver refuses no batch for its size: GetMany,
		// SetMany and DeleteMany split a batch larger than MaxKeysPerRequest
		// into several requests, and the indivisible pair cannot be split,
		// because two requests that are each indivisible are not one batch
		// that is, so they become one command however large the batch is.
		// Nothing here is a size a caller may not ask for, which is what a
		// zero says; what it does not say is that a large indivisible batch is
		// one large command, and Config.MaxKeysPerRequest says that.
		MaxBatchOps: 0,
	}
}
