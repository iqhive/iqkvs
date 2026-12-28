package redis

import (
	"context"
	"crypto/tls"
	"net"
	"strconv"
	"time"

	"github.com/redis/rueidis"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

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
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, own: own, database: cfg.DB}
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
		// Client-side caching is opt-in per section 34, and leaving the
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
	switch {
	case c.PipelineConnections == 1:
		// The exponent of one is zero, and the library takes a zero for a
		// setting nobody made: it then opens up to four connections to a
		// single server. It takes anything below zero for one.
		option.PipelineMultiplex = -1
	case c.PipelineConnections > 1:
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
		"CAS",
		"Versioning",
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
