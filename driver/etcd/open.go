package etcd

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Open connects to etcd and returns a store that owns its connection.
//
// It returns a usable store or an error and never both nothing. The
// configuration is validated before anything is dialled, so a mistake in it
// arrives as a structured error naming the field rather than as a dial failure,
// and the one bounded check section 2 item 8 allows is the liveness call and
// the probe together under a single deadline.
//
// The store owns the client it built and closes it in Close. A caller who
// already has a client uses [New] instead, and keeps the ownership.
func Open(ctx context.Context, cfg Config, opts ...Option) (*Store, error) {
	cfg = cfg.apply(opts)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	clientCfg, err := cfg.clientConfig()
	if err != nil {
		return nil, err
	}
	// The counter is installed before the client is built, so that every
	// connection it opens is counted from the first one.
	tracked := &connections{}
	clientCfg.DialOptions = append(clientCfg.DialOptions, grpc.WithStatsHandler(tracked))

	client, err := clientv3.New(clientCfg)
	if err != nil {
		// A dial failure is not a configuration failure, and the classifier is
		// what tells a caller which of the two this is. The text is taken from
		// the scrub because the client library reports the endpoint it could
		// not reach, and an endpoint a caller wrote as a URL can carry a
		// password in its own text.
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, cfg.scrub(err), classify(err, false, false))
	}

	store, err := newStore(ctx, cfg, client, driverutil.Owned)
	if store != nil {
		store.conns = tracked
	}
	if err != nil {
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
// administrative calls they may not have asked for. [WithProbe] asks for it
// anyway.
func New(ctx context.Context, client *clientv3.Client, cfg Config, opts ...Option) (*Store, error) {
	if client == nil {
		return nil, driverutil.InvalidConfig(driverName, "client", "is nil; New borrows a client and there is nothing to borrow")
	}
	cfg = cfg.apply(opts)
	if err := cfg.validateBorrowed(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()
	return newStore(ctx, cfg, client, driverutil.Borrowed)
}

// newStore assembles the store, describes it, and performs the one bounded
// check both constructors are allowed.
func newStore(ctx context.Context, cfg Config, client *clientv3.Client, own driverutil.Ownership) (*Store, error) {
	s := &Store{cfg: driverutil.KeepConfig(cfg), client: client, own: own, leases: newLeaseSeam(cfg, client), done: make(chan struct{})}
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
	// The feature set is built last, because it is the descriptor narrowed and
	// the descriptor is not finished until the probe has run.
	s.features = iqkvs.FeatureSetOf(s).Without(^s.desc.Capabilities)

	if cfg.Logger != nil {
		cfg.Logger.Info("opened an etcd store",
			"driver", driverName,
			"endpoints", len(cfg.Endpoints),
			"prefix_set", cfg.Prefix != "",
			"leases", cfg.Leases.String(),
			"client", own.String(),
			"probed", s.desc.Probed,
			"probe_answered", report.Answered,
			"probe_denied", report.Denied)
	}
	return s, nil
}

// clientConfig turns the configuration into the client library's own.
//
// Everything that can fail here fails before a connection is attempted, which
// is what keeps a certificate that cannot be read from arriving as a handshake
// error on somebody's first write.
func (c Config) clientConfig() (clientv3.Config, error) {
	tlsConfig, err := c.TLS.ClientConfig(driverName)
	if err != nil {
		return clientv3.Config{}, err
	}

	cfg := clientv3.Config{
		Endpoints: c.Endpoints,
		Username:  c.Username,
		Password:  c.Password,
		TLS:       tlsConfig,
		// The client library builds its own logger and writes to standard
		// error when it is given none, which the application-owned configuration rule forbids a library this
		// one links to from doing on a caller's behalf. Config.Logger is where
		// this driver's own lifecycle events go, and nothing else here writes
		// anything anywhere.
		Logger: zap.NewNop(),
		// The client library retries a range request whose connection was
		// never established and never retries a write, which is the rule this
		// repository would have written anyway: a write that may have been
		// applied must not be repeated, and a read that certainly was not sent
		// costs a round trip to repeat. Nothing here changes either half, and
		// the mapping document says so, because a driver that silently retried
		// a write would make the retry class in its errors describe something
		// that had already happened twice.
		//
		// The send limit is the cluster's own request limit, so that a request
		// too large for the cluster fails here rather than after being written
		// to the wire.
		MaxCallSendMsgSize: int(c.maxRequestBytes()),
		RejectOldCluster:   c.RejectOldCluster,
		AutoSyncInterval:   c.AutoSyncInterval,
	}
	if c.DialTimeout > 0 {
		cfg.DialTimeout = c.DialTimeout
	}
	if c.KeepAlive > 0 {
		cfg.DialKeepAliveTime = c.KeepAlive
	}
	if c.KeepAliveTimeout > 0 {
		cfg.DialKeepAliveTimeout = c.KeepAliveTimeout
	}
	return cfg, nil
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
// What is absent is therefore the endpoints, the credentials, every dial and
// keep-alive setting, the cluster checks and the whole of TLS: the client was
// dialled before this driver saw it.
func borrowedFields() []string {
	return []string{
		"Prefix",
		"Name",
		"Serializable",
		"Leases",
		"LeaseBucket",
		"LeaseHybridThreshold",
		"LeaseID",
		"MinLeaseTTL",
		"ClockSkewBound",
		"HealthTimeout",
		"DisableHealthCheck",
		"ProbeServer",
		"AllowFlush",
		"BatchReads",
		"BatchConcurrency",
		"ScanBatchSize",
		"MaxKeysPerRequest",
		"MaxTxnOps",
		"MaxRequestBytes",
		"CASAttempts",
		"Logger",
	}
}

// validateBorrowed applies the checks that still mean something over a client
// the caller built, and refuses the fields that do not.
func (c Config) validateBorrowed() error {
	if err := driverutil.RefuseUnreadFields(driverName, c, borrowedFields()); err != nil {
		return err
	}
	return c.validateShared()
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
// The scheme carries whether the transport is secured, because that is the part
// of a connection string a reader already reads that way, and the path carries
// the keyspace this store owns. Nothing in the query string can turn transport
// security off; that is a decision made in Go, where a reviewer sees it.
func ConfigFromDSN(u dsn.URL) (Config, error) {
	var cfg Config
	if err := cfg.ApplyDSN(u); err != nil {
		return Config{}, err
	}

	switch u.Scheme {
	case Scheme:
	case SchemeTLS:
		cfg.TLS.Enabled = true
	default:
		return Config{}, driverutil.InvalidConfig(driverName, "scheme",
			"is not one this driver answers to; the schemes are etcd and etcds")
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
	for _, scheme := range []string{Scheme, SchemeTLS} {
		if err := r.Register(scheme, OpenDSN); err != nil {
			return err
		}
	}
	return nil
}
