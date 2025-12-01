package redis

import (
	"context"
	"crypto/tls"
	"fmt"
	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
	"github.com/redis/rueidis"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"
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

// Open connects to Redis and returns a store that owns its connection.
//
// It returns a usable store or an error and never both nothing. The
// configuration is validated before anything is dialled, so a mistake in it
// arrives as a structured error naming the field rather than as a dial failure,
// and the one bounded check section 2 item 8 allows is the ping and the probe
// together under a single deadline.
//
// The store owns the client it built and closes it in Close. A caller who
// already has a client uses [New] instead, and keeps the ownership.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Store, error) {
	cfg = cfg.apply(opts)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	option, err := cfg.clientOption()
	if err != nil {
		return nil, err
	}
	// The dial function is wrapped before the client is built, so that every
	// connection it opens is counted from the first one.
	tracked := newConnections()
	option.DialCtxFn = tracked.dial(rueidisDial)

	client, err := rueidis.NewClient(option)
	if err != nil {
		// A dial failure is not a configuration failure, and the classifier is
		// what tells a caller which of the two this is. The classification is
		// taken from the error the library returned and the text is taken from
		// the scrub: the handshake is the one exchange the password is an
		// argument of, so this is the error that carries it when the server
		// quotes what it did not understand.
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, cfg.scrub(err), classify(err, false, false))
	}

	store, err := newStore(ctx, cfg, client, driverutil.Owned)
	if store != nil {
		store.conns = tracked
	}
	if err != nil {
		client.Close()
		return nil, err
	}
	return store, nil
}

// New builds a store over a client the caller created and still owns.
//
// Close releases nothing here: the client was lent, and closing it would break
// whatever else in the caller's program is using it. Everything in the
// configuration that describes how to dial is refused rather than ignored,
// because a configuration field that is read by nothing is how an operator
// comes to believe that transport security is on when it is the caller's client
// that decides.
//
// Probing is off by default over a borrowed client, for the reason section 4
// gives: the credentials are the caller's and the diagnostics are
// administrative commands they may not have asked for. [WithProbe] asks for it
// anyway.
func New(ctx context.Context, client rueidis.Client, cfg Config, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, driverutil.InvalidConfig(driverName, "client", "is nil; New borrows a client and there is nothing to borrow")
	}
	cfg = cfg.apply(opts)
	if err := cfg.validateBorrowed(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	// The deployment shape is the client's rather than the configuration's,
	// and the client knows it. Reading it here is what makes the same-slot rule
	// apply to a borrowed cluster client without the caller having to say so
	// twice.
	cfg.Cluster = client.Mode() == rueidis.ClientModeCluster

	return newStore(ctx, cfg, client, driverutil.Borrowed)
}

// newStore assembles the store, describes it, and performs the one bounded
// check both constructors are allowed.
func newStore(ctx context.Context, cfg Config, client rueidis.Client, own driverutil.Ownership) (*Store, error) {
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, own: own}
	s.desc = s.describe()
	s.check = driverutil.OpenCheck{
		Driver: driverName,
		Health: driverutil.HealthConfig{
			Timeout:  cfg.HealthTimeout,
			Disabled: cfg.DisableHealthCheck,
		},
		Ownership:   own,
		Mode:        driverutil.ProbeServerMode(cfg.ProbeServer),
		Ping:        s.ping,
		Diagnostics: s.diagnostics(),
	}

	report, err := s.check.Run(ctx, &s.desc)
	if err != nil {
		return nil, err
	}
	s.probe = report
	s.settleSupport()

	if cfg.Logger != nil {
		cfg.Logger.Info("opened a redis store",
			"driver", driverName,
			"addresses", len(cfg.Addrs),
			"cluster", cfg.Cluster,
			"client", own.String(),
			"probed", s.desc.Probed,
			"probe_answered", report.Answered,
			"probe_denied", report.Denied)
	}
	return s, nil
}

// clientOption turns the configuration into the client library's own.
//
// Everything that can fail here fails before a connection is attempted, which
// is what keeps a certificate that cannot be read from arriving as a handshake
// error on somebody's first write.
func (c Config) clientOption() (rueidis.ClientOption, error) {
	tlsConfig, err := c.TLS.ClientConfig(driverName)
	if err != nil {
		return rueidis.ClientOption{}, err
	}

	option := rueidis.ClientOption{
		InitAddress: c.Addrs,
		Username:    c.Username,
		Password:    c.Password,
		ClientName:  c.ClientName,
		SelectDB:    c.DB,
		TLSConfig:   tlsConfig,
		// The library guesses at a cluster when it is handed one address and
		// finds cluster mode on. Saying which deployment this is removes the
		// guess, and with it the case where a single server behind a proxy is
		// addressed as a cluster.
		ForceSingleClient: !c.Cluster && c.SentinelMaster == "",
		// A read this driver did not ask to be retried is a read this driver
		// reports honestly. Retrying is the caller's decision, made on the
		// retry class in the error, and a client that retried underneath would
		// make that class describe something that had already happened twice.
		DisableRetry: true,
		// Client-side caching is opt-in per the driver contract, and leaving the
		// library's cache on while nothing uses it costs memory per connection
		// for nothing.
		DisableCache: c.ClientSideCacheTTL <= 0,
	}
	if c.SentinelMaster != "" {
		option.Sentinel = rueidis.SentinelOption{
			MasterSet: c.SentinelMaster,
			Username:  c.Username,
			Password:  c.Password,
		}
	}
	// The client library's constructor takes no context, so the only bound on
	// its dial and its handshake is the one set here. Defaulting it to the
	// health check's bound is what keeps Open's total time to something a
	// caller can state: the dial is bounded, and then the ping and the probe
	// are bounded again by the same number.
	option.Dialer.Timeout = c.dialBound()
	if c.WriteTimeout > 0 {
		option.ConnWriteTimeout = c.WriteTimeout
	}
	if c.KeepAlive > 0 {
		option.Dialer.KeepAlive = c.KeepAlive
	}
	if c.SentinelMaster != "" {
		// The library dials the sentinels with the sentinel option's own
		// dialer and TLS configuration, not the client's. Left empty, a store
		// whose configuration said TLS reached its sentinels in plaintext, sent
		// them the password in it, and dialled them with no bound.
		option.Sentinel.TLSConfig = tlsConfig
		option.Sentinel.Dialer = option.Dialer
	}
	if c.PoolSize > 0 {
		option.BlockingPoolSize = c.PoolSize
	}
	if c.PipelineConnections > 0 {
		option.PipelineMultiplex = log2(c.PipelineConnections)
	}
	if c.ReadFromReplicas {
		option.SendToReplicas = func(cmd rueidis.Completed) bool { return cmd.IsReadOnly() }
	}
	return option, nil
}

// rueidisDial is the client library's own dial, which the counting wrapper
// calls.
//
// It is written out here rather than taken from the library because the
// library's is unexported. The transport security configuration is the one the
// library built from the options, so a connection secured here is secured the
// same way one the library dialled would be.
func rueidisDial(ctx context.Context, address string, dialer *net.Dialer, config *tls.Config) (net.Conn, error) {
	if config == nil {
		return dialer.DialContext(ctx, "tcp", address)
	}
	return (&tls.Dialer{NetDialer: dialer, Config: config}).DialContext(ctx, "tcp", address)
}

// log2 returns the exponent of a power of two, which is how the client library
// takes a connection count. Validate has already refused anything else.
func log2(v int) int {
	exponent := 0
	for v > 1 {
		v >>= 1
		exponent++
	}
	return exponent
}

// dialBound is how long the client library may spend establishing a connection.
//
// A caller who set neither timeout gets the health check's default for both, so
// a server that accepts a connection and never answers costs Open at most twice
// that rather than the client library's own default followed by ours.
func (c Config) dialBound() time.Duration {
	if c.DialTimeout > 0 {
		return c.DialTimeout
	}
	if c.HealthTimeout > 0 {
		return c.HealthTimeout
	}
	return driverutil.DefaultHealthTimeout
}

// borrowedFields names the configuration a store over a borrowed client still
// reads.
//
// It is a list of what is read rather than a list of what is refused, and that
// is the whole of its value. A list of fields to refuse has to be added to by
// hand every time the configuration grows, the field somebody forgets is
// accepted and then ignored, and an operator who set it believes a setting is
// in force that nothing reads. That is how the whole of the transport security
// struct came to be accepted here while only its Enabled field was refused: an
// operator could name a private certificate authority on a borrowed client and
// nothing would read the field. Listing what is read leaves every other field
// refused by default, including one added long after this was written, so a new
// field does nothing at all until whoever adds it says here that it is read.
//
// What is absent is therefore the addresses, the credentials, every dial
// timeout, the pool, the pipelining and the whole of TLS: the client was
// dialled before this driver saw it. ReadFromReplicas is absent under a
// different name, because it is the client library's SendToReplicas and is
// chosen when the client is built.
func borrowedFields() []string {
	return []string{
		"Name",
		"HealthTimeout",
		"DisableHealthCheck",
		"ProbeServer",
		"AllowEmptyKey",
		"AllowFlush",
		"BlockingDelete",
		"ClientSideCacheTTL",
		"ScanBatchSize",
		"MaxKeysPerRequest",
		"Logger",
	}
}

// validateBorrowed applies the checks that still mean something over a client
// the caller built, and refuses the fields that do not.
func (c Config) validateBorrowed() error {
	if err := driverutil.RefuseUnreadFields(driverName, c, borrowedFields()); err != nil {
		return err
	}

	switch {
	case c.HealthTimeout < 0:
		return driverutil.InvalidConfig(driverName, "HealthTimeout", "is negative")
	case c.ClientSideCacheTTL < 0:
		return driverutil.InvalidConfig(driverName, "ClientSideCacheTTL", "is negative")
	case c.ScanBatchSize < 0:
		return driverutil.InvalidConfig(driverName, "ScanBatchSize", "is negative")
	case c.MaxKeysPerRequest < 0:
		return driverutil.InvalidConfig(driverName, "MaxKeysPerRequest", "is negative")
	}
	return nil
}

// OpenDSN creates a store from a connection string.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	store, err := Open(ctx, cfg)
	if err != nil {
		// Open returns a *Store, and returning its nil one as it stands would
		// put a nil pointer inside an iqkvs.Store that is not itself nil,
		// which a caller's `if store != nil` on a failure path reads as a
		// store to close.
		return nil, err
	}
	return store, nil
}

// ConfigFromDSN builds a configuration from a connection string.
//
// It is exported so that a caller can read a string, adjust the result and then
// open the store, without the parsing and the opening being one step they
// cannot get between.
//
// The scheme carries the deployment shape, because that is the part of a
// connection string a reader already reads that way: redis-cluster addresses a
// cluster, redis-sentinel addresses a sentinel set whose master is named in the
// path, and the same with rediss in place of redis secures the transport, to
// every node and every sentinel the store reaches. Nothing in the query string
// can turn transport security off; that is a decision made in Go, where a
// reviewer sees it.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}

	sentinel := false
	switch u.Scheme {
	case Scheme:
	case SchemeTLS:
		cfg.TLS.Enabled = true
	case SchemeCluster:
		cfg.Cluster = true
	case SchemeClusterTLS:
		cfg.Cluster = true
		cfg.TLS.Enabled = true
	case SchemeSentinel:
		sentinel = true
	case SchemeSentinelTLS:
		sentinel = true
		cfg.TLS.Enabled = true
	default:
		return Config{}, driverutil.InvalidConfig(driverName, "scheme",
			"is not one this driver answers to; the schemes are redis, rediss, redis-sentinel, rediss-sentinel, redis-cluster and rediss-cluster")
	}

	// The path is the logical database everywhere except a sentinel set, where
	// it is the master to ask for. Both are one segment, and a longer path is a
	// mistake rather than something to ignore.
	segments := u.PathSegments()
	if len(segments) > 1 {
		return Config{}, driverutil.InvalidConfig(driverName, "path",
			"names more than one segment; it is the database number, or the master set under redis-sentinel and rediss-sentinel")
	}
	if len(segments) == 1 {
		switch {
		case sentinel:
			cfg.SentinelMaster = segments[0]
		default:
			db, err := strconv.Atoi(segments[0])
			if err != nil {
				// The segment is named by what it should be rather than
				// quoted: a connection string's parts reach error messages,
				// and quoting one is how a credential eventually does too.
				return Config{}, driverutil.InvalidConfig(driverName, "path",
					"is not a database number; write redis://host/0 or leave it out")
			}
			cfg.DB = db
		}
	}
	if sentinel && cfg.SentinelMaster == "" {
		return Config{}, driverutil.InvalidConfig(driverName, "path",
			"names no master set, which a sentinel scheme needs; write redis-sentinel://host/mymaster, or rediss-sentinel:// for transport security")
	}
	return cfg, nil
}

// Register adds this driver to a registry.
//
// Drivers do not register themselves at initialisation: a program that imports
// a driver has not thereby asked for it to be reachable by string, and a
// package whose import has an effect is a package that cannot be removed
// safely. A program that does want that calls this.
func Register(r *dsn.Registry) error {
	for _, scheme := range []string{Scheme, SchemeTLS, SchemeSentinel, SchemeSentinelTLS, SchemeCluster, SchemeClusterTLS} {
		if err := r.Register(scheme, OpenDSN); err != nil {
			return err
		}
	}
	return nil
}

// The settings the probe reads, named once so that the diagnostic, the report
// and the documentation cannot disagree about what was asked for.
const (
	settingAppendOnly    = "appendonly"
	settingAppendFsync   = "appendfsync"
	settingSave          = "save"
	settingMaxmemory     = "maxmemory-policy"
	settingNotifyEvents  = "notify-keyspace-events"
	settingBulkLimit     = "proto-max-bulk-len"
	settingRedisFunction = "redis-functions"
)

// diagnostics are the read-only commands of section 4 that this driver
// issues inside the one bounded check Open performs.
//
// Each of them reads the server's own configuration and changes nothing, which
// is the read-only diagnostics rule and the reason a driver is allowed to issue them at all. A
// command the credentials may not run leaves the fields it would have decided
// unknown; that is a correctly locked-down deployment rather than a failure,
// and the store it opens is usable.
func (s *Store) diagnostics() []driverutil.Diagnostic {
	return []driverutil.Diagnostic{
		{
			Name: "CONFIG GET " + settingAppendOnly + " " + settingAppendFsync + " " + settingSave,
			// Whether the data outlives the process is what the persistence
			// settings decide, so this is the command that either confirms the
			// capability or removes it.
			Capabilities: iqkvs.CapPersistent,
			Run:          s.probePersistence,
		},
		{
			Name: "CONFIG GET " + settingMaxmemory,
			// It decides no capability. Retention stays backend-configured
			// whatever this reads, because an operator can change the policy
			// while the store runs and a descriptor cannot change with it.
			// What the answer is worth is in the report and in the note.
			Run: s.probeEviction,
		},
		{
			Name: "CONFIG GET " + settingNotifyEvents,
			// It decides the watch capability, which this checkpoint does not
			// implement. The command is issued now because the setting is part
			// of what an operator needs to see in the probe's report, and
			// because a watch added later must not change what Open asks for.
			Run: s.probeNotifications,
		},
		{
			Name: "CONFIG GET " + settingBulkLimit,
			// It decides no capability and one limit, which is why it is here
			// rather than left to a published constant: proto-max-bulk-len is
			// the largest value the server will accept, an operator can lower
			// it, and a driver that published the documented default as a fact
			// would validate against a number this server does not use.
			Run: s.probeValueLimit,
		},
		{
			Name: "FUNCTION LIST",
			// Redis Functions are a server capability rather than a
			// configuration parameter, which is why they are a separate
			// command. Nothing in this checkpoint uses them; criterion
			// criterion 34 chooses between the compare-and-swap strategies that do.
			Run: s.probeFunctions,
		},
	}
}

// probePersistence reads the persistence settings and turns them into the
// descriptor's durability.
//
// The mapping is the conservative one, because durability is a promise and an
// over-stated promise is worse than none. Only an append-only file flushed on
// every write puts a returned write on the disk; an append-only file flushed
// once a second, or a periodic snapshot, means the operating system has it and
// a power loss may not; and a server with neither loses a returned write when
// the process ends.
func (s *Store) probePersistence(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingAppendOnly, settingAppendFsync, settingSave)
	if err != nil {
		return nil, err
	}

	appendOnly := strings.EqualFold(fields[settingAppendOnly], "yes")
	fsyncAlways := strings.EqualFold(fields[settingAppendFsync], "always")
	snapshots := strings.TrimSpace(fields[settingSave]) != ""

	switch {
	case appendOnly && fsyncAlways:
		d.Durability = iqkvs.Fsynced
	case appendOnly:
		d.Durability = iqkvs.OSBuffered
	case snapshots:
		// A snapshot taken every so often is not a write that reached
		// anything: the write returned, and the process can end before the
		// next snapshot with that write in nothing but memory.
		d.Durability = iqkvs.Volatile
	default:
		d.Durability = iqkvs.Volatile
	}

	if d.Durability == iqkvs.Volatile && !snapshots {
		// Nothing writes this data anywhere, so the store does not outlive the
		// process and must not claim that it does.
		d.Capabilities &^= iqkvs.CapPersistent
	}
	return fields, nil
}

// probeEviction reads the eviction policy.
//
// It changes no field. Retention is published as backend-configured whatever
// this reads, because an operator can change maxmemory-policy with one command
// while this store runs and a descriptor is constant for the store's lifetime.
// What the policy was at Open is worth knowing, so it is reported and noted.
func (s *Store) probeEviction(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingMaxmemory)
	if err != nil {
		return nil, err
	}
	policy := fields[settingMaxmemory]
	if policy == "" {
		return fields, nil
	}
	if strings.EqualFold(policy, "noeviction") {
		d.Notes = append(d.Notes,
			"At Open the server's maxmemory-policy was noeviction, so it discards nothing of its own accord. The policy is one command away from changing, which is why retention is published as backend-configured rather than as no-eviction.")
		return fields, nil
	}
	d.Notes = append(d.Notes,
		"At Open the server's maxmemory-policy was an evicting one, so a value can disappear without anybody deleting it.")
	return fields, nil
}

// probeValueLimit reads the largest value the server accepts.
//
// It is what makes the published limits facts rather than defaults. A limit
// nobody read is published with Limits.ConfigDependent set, which a strict
// requirement refuses; reading it is how a store that was probed stops refusing
// every strict caller for a reason that has nothing to do with its
// capabilities.
func (s *Store) probeValueLimit(ctx context.Context, d *iqkvs.Descriptor) (map[string]string, error) {
	fields, err := s.configGet(ctx, settingBulkLimit)
	if err != nil {
		return nil, err
	}
	limit, err := strconv.Atoi(fields[settingBulkLimit])
	if err != nil || limit <= 0 {
		// The server answered with something that is not a size. Leaving the
		// published default in place and marking the limits unverified is the
		// honest outcome, and it is what a denial produces too.
		return fields, driverutil.Denied("CONFIG GET "+settingBulkLimit, errBulkLimitNotASize)
	}
	d.Limits.MaxValueBytes = limit
	if d.Limits.MaxKeyBytes > limit {
		// A key is a bulk string like any other, so a server that accepts less
		// than this driver's own key limit is the binding one.
		d.Limits.MaxKeyBytes = limit
	}
	return fields, nil
}

// probeNotifications reads the keyspace notification configuration, which is
// what a watch would need.
func (s *Store) probeNotifications(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	return s.configGet(ctx, settingNotifyEvents)
}

// probeFunctions reports whether the server has Redis Functions.
//
// A server that does not have the command has answered the question: there are
// no functions on it, and that is a fact rather than a gap. A server whose
// credentials may not run the command has not answered it, and the difference
// matters because only the second leaves anything unverified. Nothing in this
// checkpoint uses the answer; criterion 34 chooses between the
// compare-and-swap strategies that would.
func (s *Store) probeFunctions(ctx context.Context, _ *iqkvs.Descriptor) (map[string]string, error) {
	err := s.client.Do(ctx, s.client.B().FunctionList().Build()).Error()
	switch {
	case err == nil:
		return map[string]string{settingRedisFunction: "available"}, nil
	case commandAbsent(err):
		return map[string]string{settingRedisFunction: "unavailable"}, nil
	case refusedByPermission(err):
		return map[string]string{settingRedisFunction: "unknown"}, driverutil.Denied("FUNCTION LIST", s.cfg.scrub(err))
	default:
		return nil, s.cfg.scrub(err)
	}
}

// configGet issues one CONFIG GET and returns the settings it named.
//
// A server that refuses the command, or has none, is reported through
// [driverutil.Denied], which is what separates credentials that may not run a
// command from a server that failed to answer. Both leave the fields unknown;
// only one of them is worth an operator's attention.
func (s *Store) configGet(ctx context.Context, names ...string) (map[string]string, error) {
	result := s.client.Do(ctx, s.client.B().ConfigGet().Parameter(names...).Build())
	if err := result.Error(); err != nil {
		// The probe's report is printed by operators, so the error goes into it
		// with the credentials taken out, for the same reason the ping's does:
		// a connection that authenticates lazily can answer any command with
		// the handshake's own failure.
		if deniedByServer(err) {
			return nil, driverutil.Denied("CONFIG GET "+strings.Join(names, " "), s.cfg.scrub(err))
		}
		return nil, s.cfg.scrub(err)
	}
	fields, err := result.AsStrMap()
	if err != nil {
		return nil, err
	}
	// A setting the server did not return is a setting this driver did not
	// learn, and the empty string it would otherwise read as is a value.
	out := make(map[string]string, len(names))
	for _, name := range names {
		if value, ok := fields[name]; ok {
			out[name] = value
		}
	}
	if len(out) == 0 {
		return nil, driverutil.Denied("CONFIG GET "+strings.Join(names, " "), errNoSettingReturned)
	}
	return out, nil
}

// deniedByServer reports whether the server declined to answer a diagnostic, as
// opposed to failing to.
//
// Two shapes mean the same thing to a diagnostic that reads a setting. An
// access control list that does not permit the command answers NOPERM, and a
// server, proxy or emulator that does not have the command answers that the
// command is unknown. In both cases the server is working and this driver does
// not have the answer, which section 4 treats as a field left unknown rather
// than as an Open that failed.
func deniedByServer(err error) bool {
	return refusedByPermission(err) || commandAbsent(err)
}

// refusedByPermission reports the credentials being insufficient, which is what
// a correctly locked-down deployment answers.
func refusedByPermission(err error) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	return strings.HasPrefix(text, "NOPERM") || strings.Contains(text, "is disabled")
}

// commandAbsent reports the server not having the command at all.
//
// For a setting that is a refusal like any other: a setting that cannot be read
// is unknown however it came to be unreadable. For a server capability it is
// the answer rather than a refusal, because a server without the command is a
// server without the capability.
func commandAbsent(err error) bool {
	if err == nil {
		return false
	}
	text := err.Error()
	for _, prefix := range []string{"ERR unknown command", "ERR unknown subcommand", "ERR Unknown subcommand"} {
		if strings.HasPrefix(text, prefix) {
			return true
		}
	}
	return strings.Contains(text, "unknown command")
}
