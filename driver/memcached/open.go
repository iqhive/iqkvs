package memcached

import (
	"context"
	"fmt"
	"time"

	"github.com/bradfitz/gomemcache/memcache"

	"github.com/iqhive/iqkvs"
	"github.com/iqhive/iqkvs/dsn"
	"github.com/iqhive/iqkvs/internal/driverutil"
)

// Open connects to memcached and returns a store that owns its connections.
//
// It returns a usable store or an error and never both nothing. The
// configuration is validated before anything is dialled, so a mistake in it
// arrives as a structured error naming the field rather than as a dial failure,
// and the one bounded check section 2 item 8 allows is the liveness command
// and the probe together under a single deadline.
//
// Which concrete type comes back follows from [Config.Protocol], because the
// four protocols do not afford the same operations. [Store] says how a caller
// asks what they got.
func Open(ctx context.Context, cfg Config, opts ...Option) (Store, error) {
	cfg = cfg.apply(opts)
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	d, err := newDialer(cfg)
	if err != nil {
		return nil, err
	}

	tr, native := newTransport(cfg, d)
	s, err := newStore(ctx, cfg, d, tr, native, driverutil.Owned)
	if err != nil {
		// Whatever was dialled before the failure is released here, because a
		// constructor that returns an error has returned nothing the caller
		// can close.
		_ = tr.close()
		return nil, err
	}
	return s, nil
}

// New builds a store over a memcached client the caller created and still owns.
//
// Close releases nothing of the caller's here: the client was lent, and closing
// it would break whatever else in their program is using it. It releases the
// one connection this driver opened for itself, which is the helper the stats
// read needs.
//
// Only the adapter can be borrowed, because it is the only variant with a
// client somebody else's code could have built. The other three are this
// package's own and there is nothing to lend.
//
// [Config.Addrs] is still required and is the one place this driver's
// constructor pair differs from its Redis sibling's. The maintained client does
// not disclose the servers it holds, so the addresses are the only way the
// stats read that [Store.Len] and the probe depend on can reach a server. They
// are not dialled for the store's own traffic.
//
// They should name every server the lent client holds, and the order does not
// matter. This driver cannot check either: the client's server list is not
// reachable through its API, so there is nothing to compare the addresses with.
// What it does instead is refuse to depend on the order, by asking every named
// server for an item rather than the one a hashing rule would choose. A server
// the caller does not name is the one case that stays wrong, and it is wrong in
// a way a caller can see once it is stated: [Store.Len] and [Store.Bytes] count
// the named servers only, and an item on an unnamed one reads as having no
// expiry and as not being there. The descriptor says as much for the store it
// returns.
//
// Probing is off by default over a borrowed client, for the reason section 4
// gives: the connection is the caller's and the diagnostics are commands they
// did not ask for. [WithProbe] asks for it anyway.
//
// [Config.TLS] is refused here rather than read. A lent client dials for itself
// and discloses nothing about how, so this constructor cannot secure what the
// store's requests travel over, and a configuration that said otherwise would be
// an operator believing in a transport they do not have. A secured connection is
// built by [Open].
func New(ctx context.Context, client *memcache.Client, cfg Config, opts ...Option) (Store, error) {
	if client == nil {
		return nil, driverutil.InvalidConfig(driverName, "client", "is nil; New borrows a client and there is nothing to borrow")
	}
	cfg = cfg.apply(opts)
	if cfg.Protocol == ProtocolDefault {
		// There is one client to borrow and it is the adapter's, so a caller
		// who named no protocol has named this one. Resolving it here rather
		// than refusing it is what keeps New usable without a caller having to
		// say the only thing it could have meant.
		cfg.Protocol = ProtocolAdapter
	}
	if err := cfg.validateBorrowed(); err != nil {
		return nil, err
	}
	cfg = cfg.normalise()

	d, err := newDialer(cfg)
	if err != nil {
		return nil, err
	}
	tr := borrowAdapterClient(client)
	return newStore(ctx, cfg, d, tr, client, driverutil.Borrowed)
}

// newTransport builds the wire implementation a configuration selects, and the
// client the escape hatch hands back for it.
func newTransport(cfg Config, d dialer) (transport, any) {
	switch cfg.Protocol {
	case ProtocolAdapter:
		client := newAdapterClient(cfg, d)
		return client, client.client
	case ProtocolText:
		client := newTextClient(cfg, d, newKetamaRing(cfg.Addrs))
		return client, client
	case ProtocolBinary:
		client := newBinaryClient(cfg, d)
		return client, client
	case ProtocolMeta, ProtocolDefault:
		client := newMetaClient(cfg, d)
		return client, client
	default:
		client := newMetaClient(cfg, d)
		return client, client
	}
}

// newStore assembles the store, describes it, and performs the one bounded
// check both constructors are allowed.
func newStore(ctx context.Context, cfg Config, d dialer, tr transport, native any, own driverutil.Ownership) (Store, error) {
	instance, err := newInstance()
	if err != nil {
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName, err,
			driverutil.Classification{Kind: iqkvs.KindInternal, Retry: iqkvs.RetryNever})
	}

	s := &store{
		cfg:      driverutil.KeepConfig(cfg),
		tr:       tr,
		encoder:  cfg.encoder(),
		own:      own,
		native:   native,
		instance: instance,
	}
	s.help, s.ownsHelper = newHelper(cfg, d, tr, own)
	s.desc = s.describe()
	s.check = driverutil.OpenCheck{
		Driver: driverName,
		Health: driverutil.HealthConfig{
			Timeout:  cfg.HealthTimeout,
			Disabled: cfg.DisableHealthCheck,
		},
		Ownership:   own,
		Mode:        driverutil.ProbeServerMode(cfg.ProbeServer),
		Ping:        tr.ping,
		Diagnostics: s.diagnostics(),
	}

	report, checkErr := s.check.Run(ctx, &s.desc)
	if checkErr != nil {
		s.closeHelper()
		return nil, checkErr
	}
	s.probe = report
	s.settleSupport()

	if available, known := s.protocolAvailable(); known && !available {
		// A silent fall-back to another protocol would change the capability
		// set under a caller who asked for one, and a store that opened and
		// then failed on its first command would be worse still. the memcached protocol choice
		// records this as a decision rather than as an inheritance.
		s.closeHelper()
		return nil, driverutil.Wrap(iqkvs.OpOpen, driverName,
			fmt.Errorf("%w: memcached: the server does not speak the %s protocol this store was configured for; name another with the protocol parameter",
				iqkvs.ErrUnsupported, s.tr.protocol()),
			driverutil.Classification{Kind: iqkvs.KindUnsupported, Retry: iqkvs.RetryNever})
	}

	if cfg.Logger != nil {
		cfg.Logger.Info("opened a memcached store",
			"driver", driverName,
			"protocol", string(s.tr.protocol()),
			"servers", len(cfg.Addrs),
			"client", own.String(),
			"probed", s.desc.Probed,
			"probe_answered", report.Answered,
			"probe_denied", report.Denied)
	}
	return s.shape(), nil
}

// shape returns the store under the type whose method set matches what its
// protocol can do.
//
// It is the one place the three exported shapes are chosen, so a protocol whose
// features change changes its capabilities and its method set together rather
// than one of the two.
func (s *store) shape() Store {
	features := s.tr.features()
	switch {
	case features.casWrite && features.casDelete && features.exists:
		return &metaStore{versionedStore: versionedStore{store: s}}
	case features.casWrite && features.casDelete:
		return &versionedStore{store: s}
	default:
		return s
	}
}

// newHelper returns whatever will issue the commands the chosen protocol
// cannot, and whether the store owns it.
//
// The two text protocols are their own helper, which costs nothing. The binary
// client and the adapter get a small classic client of their own, which is a
// second kind of connection and is the price those two variants pay for a
// remaining-expiry read and, for the adapter, for a stats command at all.
//
// Ownership decides how the adapter's helper places a key, and it is the whole
// reason placement is a parameter. Where this driver built the maintained
// client it built it from these addresses in this order, so mirroring that
// client's rule reaches the same server it would. Where the caller built it,
// this driver has never seen the client's server list and cannot read it, so
// there is no rule to mirror and the helper asks every server instead.
func newHelper(cfg Config, d dialer, tr transport, own driverutil.Ownership) (helper, bool) {
	switch client := tr.(type) {
	case *metaClient:
		return client, false
	case *textClient:
		return client, false
	case *adapterClient:
		if own == driverutil.Borrowed {
			// A borrowed client's servers are not this list. They may be in
			// another order, and there may be more of them, and nothing in the
			// client's API discloses either. A helper that mirrored a rule
			// against the wrong list would ask a server that does not hold the
			// key and report an item that exists as having no expiry and as
			// not being there, silently and with no error, which is worse than
			// the round trips asking everybody costs.
			return searchingHelper{newTextClient(cfg, d, newModulus(cfg.Addrs))}, true
		}
		// This driver built the client from these addresses, so the maintained
		// client's own rule over this list is the server it would have asked.
		return newTextClient(cfg, d, newModulus(cfg.Addrs)), true
	default:
		return newTextClient(cfg, d, newKetamaRing(cfg.Addrs)), true
	}
}

// searchingHelper is the helper for a client whose key placement this driver
// cannot know.
//
// It is the classic text client with one method replaced, because everything
// else the helper does is already about every server: a stats read visits them
// all and sums the answers, and the meta-support question is about the build
// rather than about a key. Only the expiry read is per key, and only it has to
// stop guessing where the key is.
type searchingHelper struct{ *textClient }

// remaining reads an item's remaining expiry from whichever server holds it.
func (h searchingHelper) remaining(ctx context.Context, key string) (time.Duration, bool, uint64, bool, error) {
	return h.remainingAnywhere(ctx, key)
}

// The store reaches two of the helper's seams by type assertion rather than
// through the interface: the probe lowers the bound on the body a reply may
// carry to whatever the server reports, and the connection count is read the
// same way. Both arrive here by promotion through an embedded pointer, and an
// embedded value would quietly lose them, leaving a helper that parses to the
// default bound and reports no connections with nothing failing. Asserting them
// costs a compile and states which methods this type exists to keep.
var (
	_ helper                             = searchingHelper{}
	_ interface{ setValueLimit(int64) }  = searchingHelper{}
	_ interface{ openConnections() int } = searchingHelper{}
)

// closeHelper releases the helper on the paths where there is no store to
// return, so that a failed Open leaves no connection behind.
func (s *store) closeHelper() {
	if s.ownsHelper && s.help != nil {
		_ = s.help.close()
	}
}

// AdapterClient returns the maintained client behind a store on the adapter
// protocol.
//
// It exists because [Store.Client] has to declare its result as any: the client
// a store issues its commands through is the protocol's, and the four protocols
// do not share a type. This is the one a caller is likely to want back, and it
// reports false rather than panicking for a store on any other protocol.
func AdapterClient(s Store) (*memcache.Client, bool) {
	client, ok := s.Client().(*memcache.Client)
	return client, ok
}

// OpenDSN creates a store from a connection string.
func OpenDSN(ctx context.Context, u dsn.URL) (iqkvs.Store, error) {
	cfg, err := ConfigFromDSN(u)
	if err != nil {
		return nil, err
	}
	return Open(ctx, cfg)
}

// ConfigFromDSN builds a configuration from a connection string.
//
// It is exported so that a caller can read a string, adjust the result and then
// open the store, without the parsing and the opening being one step they
// cannot get between.
//
// The scheme carries whether the transport is secured, because that is the part
// of a connection string a reader already reads that way. Nothing in the query
// string can turn transport security off; that is a decision made in Go, where
// a reviewer sees it.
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
			"is not one this driver answers to; the schemes are memcached and memcacheds")
	}
	if len(u.PathSegments()) > 0 {
		// memcached has no database to select and no master set to name, so a
		// path is a mistake rather than something to ignore.
		return Config{}, driverutil.InvalidConfig(driverName, "path",
			"names something memcached does not have; a memcached connection string is hosts and parameters alone")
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
