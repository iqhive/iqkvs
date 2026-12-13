package goredis

import (
	"context"
	"crypto/tls"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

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
//
// A client built here has retries off. The reason is in retry.go and is section
// 6's: a retried write is an ambiguous write the caller was never told about.
// There is no option to turn them on, because a caller who wants them has [New]
// and their own client, where the choice is theirs and is reported rather than
// hidden.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Store, error) {
	cfg = cfg.apply(opts)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	tlsConfig, err := cfg.TLS.ClientConfig(driverName)
	if err != nil {
		return nil, err
	}

	// The dial function is wrapped before the client is built, so that every
	// connection it opens is counted from the first one.
	tracked := newConnections()
	client := cfg.newClient(tlsConfig, tracked)

	store, err := newStore(ctx, cfg, client, driverutil.Owned)
	if store != nil {
		store.conns = tracked
	}
	if err != nil {
		// The client was built here, so it is closed here. Its own Close can
		// fail, and the failure that matters to the caller is the one that
		// stopped the store from opening.
		_ = client.Close()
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
//
// What a borrowed client arrives with is the interesting half. Its dial
// options, its routing, its transport security and its retry policy were all
// chosen by somebody else, so the descriptor fields that follow from them are
// reported as unknown rather than as what [Open] would have stated. The retry
// policy is read and published, because that one is a promise the caller is
// entitled to know this store cannot make on their behalf.
func New(ctx context.Context, client redis.UniversalClient, cfg Config, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, driverutil.InvalidConfig(driverName, "client", "is nil; New borrows a client and there is nothing to borrow")
	}
	cfg = cfg.apply(opts)
	if err := cfg.validateBorrowed(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	// The deployment shape is the client's rather than the configuration's,
	// and the client's type is what says so. Reading it here is what makes the
	// same-slot rule apply to a borrowed cluster client without the caller
	// having to say so twice.
	_, cfg.Cluster = client.(*redis.ClusterClient)

	return newStore(ctx, cfg, client, driverutil.Borrowed)
}

// newStore assembles the store, describes it, and performs the one bounded
// check both constructors are allowed.
func newStore(ctx context.Context, cfg Config, client redis.UniversalClient, own driverutil.Ownership) (*Store, error) {
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, own: own, retries: retryPolicyOf(client, own)}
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
		cfg.Logger.Info("opened a redis store over go-redis",
			"driver", driverName,
			"addresses", len(cfg.Addrs),
			"cluster", cfg.Cluster,
			"client", own.String(),
			"retries", s.retries.public().Retries,
			"probed", s.desc.Probed,
			"probe_answered", report.Answered,
			"probe_denied", report.Denied)
	}
	return s, nil
}

// newClient builds the client library's own client for the deployment the
// configuration names.
//
// The shape is stated rather than guessed. go-redis's universal constructor
// reads several addresses as a cluster, so a replicated pair behind one name
// would be addressed as a cluster and every command would be routed by a slot
// nobody assigned. Naming the constructor removes the guess, which is the same
// reason the other Redis driver tells its library not to guess.
func (c Config) newClient(tlsConfig *tls.Config, tracked *connections) redis.UniversalClient {
	// The dial function is the library's own, wrapped so that the connections
	// it opens are counted. Building it from an Options carrying only what
	// dialling reads is what keeps the wrapper from deciding anything: the
	// address, the deadline and the transport security are the library's.
	dial := tracked.dial(redis.NewDialer(&redis.Options{
		DialTimeout: c.dialBound(),
		TLSConfig:   tlsConfig,
	}))

	switch {
	case c.SentinelMaster != "":
		return redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:    c.SentinelMaster,
			SentinelAddrs: c.Addrs,
			// The sentinels are asked with the same credentials as the server
			// unless a deployment says otherwise, which is what a caller who
			// set one password and expected it to be used means.
			SentinelUsername: c.Username,
			SentinelPassword: c.Password,
			Username:         c.Username,
			Password:         c.Password,
			DB:               c.DB,
			ClientName:       c.ClientName,
			TLSConfig:        tlsConfig,
			Dialer:           dial,
			MaxRetries:       noRetries,
			// The caller's context is the bound on an operation, which this
			// library honours only when it is asked to. See retry.go.
			ContextTimeoutEnabled: true,
			DialTimeout:           c.dialBound(),
			ReadTimeout:           c.ReadTimeout,
			WriteTimeout:          c.WriteTimeout,
			PoolSize:              c.PoolSize,
			MinIdleConns:          c.MinIdleConns,
		})
	case c.Cluster:
		client := redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:      c.Addrs,
			Username:   c.Username,
			Password:   c.Password,
			ClientName: c.ClientName,
			TLSConfig:  tlsConfig,
			Dialer:     dial,
			// This governs each node's client and not the cluster client's own
			// loop, which is bounded by MaxRedirects and resends a command that
			// failed on its connection as readily as one that was redirected.
			// What keeps a write out of that loop is in retry.go.
			MaxRetries: noRetries,
			// The caller's context is the bound on an operation, which this
			// library honours only when it is asked to. See retry.go.
			ContextTimeoutEnabled: true,
			// Following MOVED and ASK is not a retry and is not optional: it
			// is how a cluster tells a client where a slot is, and a client
			// that ignored it would fail every command for a slot that had
			// moved. The library's own default bound is left in place.
			ReadOnly:     c.ReadFromReplicas,
			DialTimeout:  c.dialBound(),
			ReadTimeout:  c.ReadTimeout,
			WriteTimeout: c.WriteTimeout,
			PoolSize:     c.PoolSize,
			MinIdleConns: c.MinIdleConns,
		})
		client.OnNewNode(func(node *redis.Client) { node.AddHook(freshAttempt{}) })
		return client
	default:
		return redis.NewClient(&redis.Options{
			// One address, because this is one server. A configuration naming
			// several without naming a cluster or a sentinel set addresses the
			// first of them, which is what the other Redis driver does with
			// the same configuration.
			Addr:       c.Addrs[0],
			Username:   c.Username,
			Password:   c.Password,
			ClientName: c.ClientName,
			DB:         c.DB,
			TLSConfig:  tlsConfig,
			Dialer:     dial,
			MaxRetries: noRetries,
			// The caller's context is the bound on an operation, which this
			// library honours only when it is asked to. See retry.go.
			ContextTimeoutEnabled: true,
			DialTimeout:           c.dialBound(),
			ReadTimeout:           c.ReadTimeout,
			WriteTimeout:          c.WriteTimeout,
			PoolSize:              c.PoolSize,
			MinIdleConns:          c.MinIdleConns,
		})
	}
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
// timeout, the pool and the whole of TLS: the client was dialled before this
// driver saw it. ReadFromReplicas is absent under a different name, because it
// is the client library's ReadOnly and is chosen when the client is built.
func borrowedFields() []string {
	return []string{
		"Name",
		"HealthTimeout",
		"DisableHealthCheck",
		"ProbeServer",
		"AllowEmptyKey",
		"AllowFlush",
		"BlockingDelete",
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
//
// The grammar is the other driver's grammar wherever the field is the same
// field, so a connection string that opened one store opens the other, and it
// differs where the client libraries differ: this one has readtimeout and
// minidle, and has no parameter for the pipelining the other library does or
// for the client-side cache this driver does not claim.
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
//
// It claims the same six schemes the other Redis driver claims, and that is
// the decision rather than an oversight. A connection string names a backend,
// the design gives Redis four of these schemes, the other two are those
// four's sentinel and cluster shapes with transport security on, and "redis://"
// cannot mean two different drivers in one process. So a registry that already has them
// refuses these by name, which is what a program that registered both would
// want to be told: the registry's error names the scheme, and the register
// subpackage turns it into a panic at initialisation rather than a store opened
// through whichever driver happened to be imported first.
func Register(r *dsn.Registry) error {
	for _, scheme := range []string{Scheme, SchemeTLS, SchemeSentinel, SchemeSentinelTLS, SchemeCluster, SchemeClusterTLS} {
		if err := r.Register(scheme, OpenDSN); err != nil {
			return err
		}
	}
	return nil
}
